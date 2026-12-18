"""Đồ án 5/6 – Một lệnh chạy end-to-end: Bronze → Silver → Gold → Serving (+ quality gate, log).

    python src/run_pipeline.py                       # snapshot Tiki/Trends mới nhất trong data/raw
    python src/run_pipeline.py --tiki-run run_20261023T112429466622Z --shuffle-partitions 8
    python src/run_pipeline.py --raw-root tests/fixtures/raw --lake-root /tmp/lake

Luồng an toàn (không công bố output sai):
  1. Kiểm tra Bronze (manifest bytes + sha256).
  2. Ghi Silver/Gold vào <lake>/_staging/<run_id>/.
  3. Đọc lại staging, chạy quality gate G1–G6. FAIL → exit 3, KHÔNG publish.
  4. Publish: thay từng partition snapshot_date (overwrite theo snapshot → rerun idempotent).
  5. Ghi <lake>/_meta/latest.json (commit marker) + chạy serving query + log JSONL.
Exit code: 0 SUCCESS | 1 lỗi input/config/runtime | 3 quality gate FAIL.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

from common import PROJECT_ROOT, RAW_ROOT

DEFAULT_LAKE = Path(os.getenv("LAKE_ROOT", PROJECT_ROOT / "data" / "lake"))
DEFAULT_LOG = PROJECT_ROOT / "logs" / "pipeline_runs.jsonl"

PARTITIONED = {  # table -> partition column (None = thay cả bảng)
    "silver/products": "snapshot_date",
    "silver/products_rejected": "snapshot_date",
    "silver/trend_interest": None,
    "gold/product_affiliate": "snapshot_date",
    "gold/category_label_summary": "snapshot_date",
}


def git_commit() -> str | None:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=PROJECT_ROOT,
                                       stderr=subprocess.DEVNULL, text=True).strip()
    except Exception:
        return None


def build_spark(shuffle_partitions: int, master: str):
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder.master(master).appName("affiliate-lakehouse")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def quality_gates(spark, stage: Path, input_rows: int) -> tuple[list[dict], dict]:
    """G1–G6 trên dữ liệu đã ghi ở staging (đọc lại từ đĩa, không dùng DataFrame trong bộ nhớ)."""
    from pyspark.sql import functions as F
    import lakehouse as L

    silver = spark.read.parquet((stage / "silver/products").as_posix())
    rej_path = stage / "silver/products_rejected"
    if L.data_files(rej_path):
        rejected = spark.read.parquet(rej_path.as_posix())
    else:  # không có bản ghi lỗi → Spark không ghi file nào
        rejected = spark.createDataFrame([], "reject_reason string")
    gp = spark.read.parquet((stage / "gold/product_affiliate").as_posix())
    gs = spark.read.parquet((stage / "gold/category_label_summary").as_posix())

    n_silver, n_rej = silver.count(), rejected.count()
    n_gp, n_gs = gp.count(), gs.count()
    silver_gmv = silver.select(F.sum(F.col("price_vnd") * F.col("quantity_sold"))).first()[0] or 0
    gs_items, gs_gmv = gs.select(F.sum("item_count"), F.sum("gmv_proxy_vnd")).first()
    gp_gmv = gp.select(F.sum("gmv_proxy_vnd")).first()[0] or 0
    dup_silver = n_silver - silver.select("snapshot_date", "product_id").distinct().count()
    dup_gp = n_gp - gp.select("snapshot_date", "product_id").distinct().count()
    dup_gs = n_gs - gs.select("snapshot_date", "category_id", "affiliate_label").distinct().count()
    null_req = silver.filter(
        F.col("product_id").isNull() | F.col("price_vnd").isNull() | F.col("category_id").isNull()
        | F.col("snapshot_date").isNull()).count()
    null_trend = gp.filter(F.col("avg_trend_interest").isNull() | F.col("affiliate_label").isNull()).count()
    reasons = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}

    # Thứ tự cột theo contract (Parquet partitioned đưa cột partition xuống cuối khi đọc lại)
    def contract_ok(df, contract):
        return sorted(L.schema_of(df)) == sorted(contract)

    gates = [
        {"id": "G1", "name": "input = accepted + rejected", "expected": input_rows,
         "actual": n_silver + n_rej, "pass": input_rows == n_silver + n_rej},
        {"id": "G2", "name": "silver key unique & required not null", "expected": "dup=0,null=0",
         "actual": f"dup={dup_silver},null={null_req}", "pass": dup_silver == 0 and null_req == 0},
        {"id": "G3", "name": "gold product grain = silver grain", "expected": f"rows={n_silver},dup=0",
         "actual": f"rows={n_gp},dup={dup_gp}", "pass": n_gp == n_silver and dup_gp == 0},
        {"id": "G4", "name": "gold summary KPI reconcile with silver",
         "expected": f"items={n_silver},gmv={silver_gmv}", "actual": f"items={gs_items},gmv={gs_gmv}|gp_gmv={gp_gmv}",
         "pass": gs_items == n_silver and gs_gmv == silver_gmv == gp_gmv and dup_gs == 0},
        {"id": "G5", "name": "every product has trend interest & label", "expected": 0,
         "actual": null_trend, "pass": null_trend == 0},
        {"id": "G6", "name": "schema contract", "expected": "match",
         "actual": "match" if (contract_ok(silver, L.SILVER_PRODUCTS_COLUMNS)
                               and contract_ok(gp, L.GOLD_PRODUCT_COLUMNS)
                               and contract_ok(gs, L.GOLD_SUMMARY_COLUMNS)) else "mismatch"},
    ]
    gates[-1]["pass"] = gates[-1]["actual"] == "match"
    rows = {"input": input_rows, "silver_accepted": n_silver, "silver_rejected": n_rej,
            "reject_reasons": reasons, "gold_products": n_gp, "gold_summary_rows": n_gs,
            "gmv_proxy_vnd": int(silver_gmv)}
    return gates, rows


def _replace_dir(src: Path, dst: Path) -> None:
    """Thay dst bằng src bằng rename (cùng filesystem). Không phải giao dịch ACID; xem README."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    trash = dst.with_name(dst.name + ".__old")
    if trash.exists():
        shutil.rmtree(trash)
    if dst.exists():
        dst.rename(trash)
    src.rename(dst)
    if trash.exists():
        shutil.rmtree(trash)


def publish(stage: Path, lake: Path, snapshot_date: str) -> list[str]:
    """Overwrite đúng partition snapshot_date của run này (kể cả khi run mới không có dòng nào)."""
    done = []
    for table, part_col in PARTITIONED.items():
        src_table = stage / table
        if part_col is None:
            _replace_dir(src_table, lake / table)
            done.append(table)
            continue
        name = f"{part_col}={snapshot_date}"
        src, dst = src_table / name, lake / table / name
        if src.exists():
            _replace_dir(src, dst)
            done.append(f"{table}/{name}")
        elif dst.exists():  # ví dụ: lần trước có bản ghi rejected, lần này 0 → xoá partition cũ
            shutil.rmtree(dst)
            done.append(f"{table}/{name} (removed: empty)")
    return done


def run(args) -> dict:
    import lakehouse as L

    started = datetime.now(timezone.utc)
    run_id = "pipe_" + started.strftime("%Y%m%dT%H%M%S%fZ")
    raw_root, lake = Path(args.raw_root).resolve(), Path(args.lake_root).resolve()
    rec = {"run_id": run_id, "started_utc": started.isoformat(), "git_commit": git_commit(),
           "config": {"raw_root": str(raw_root), "lake_root": str(lake), "master": args.master,
                      "shuffle_partitions": args.shuffle_partitions, "tiki_run": args.tiki_run,
                      "trends_run": args.trends_run},
           "status": "RUNNING", "stage_sec": {}}
    stage = lake / "_staging" / run_id
    spark = None
    t_all = time.perf_counter()

    def step(name):
        class _S:
            def __enter__(self):
                self.t = time.perf_counter()
                print(f"[{run_id}] ▶ {name}", flush=True)

            def __exit__(self, *exc):
                rec["stage_sec"][name] = round(time.perf_counter() - self.t, 3)
        return _S()

    try:
        with step("bronze_check"):
            tiki = L.find_bronze_run(raw_root, "tiki_products", args.tiki_run)
            trends = L.find_bronze_run(raw_root, "google_trends", args.trends_run)
            errs = L.verify_bronze(tiki) + L.verify_bronze(trends)
            if errs:
                raise ValueError("Bronze manifest check FAILED: " + "; ".join(errs))
            rec["snapshot"] = {"snapshot_date": tiki.ingest_date, "tiki_run": tiki.run_id,
                               "trends_run": trends.run_id}

        with step("spark_start"):
            spark = build_spark(args.shuffle_partitions, args.master)
            rec["spark_version"] = spark.version

        with step("silver"):
            bronze = L.read_bronze_products(spark, tiki)
            input_rows = bronze.count()
            silver, rejected = L.build_silver_products(spark, bronze)
            trend = L.build_silver_trend_interest(spark, trends)
            # 1 file / partition snapshot (dữ liệu nhỏ) → tránh small files
            silver.coalesce(1).write.mode("overwrite").partitionBy("snapshot_date").parquet(
                (stage / "silver/products").as_posix())
            rejected.coalesce(1).write.mode("overwrite").partitionBy("snapshot_date").parquet(
                (stage / "silver/products_rejected").as_posix())
            trend.coalesce(1).write.mode("overwrite").parquet((stage / "silver/trend_interest").as_posix())

        with step("gold"):
            s = spark.read.parquet((stage / "silver/products").as_posix())
            t = spark.read.parquet((stage / "silver/trend_interest").as_posix())
            gp, gs = L.build_gold(spark, s, t)
            gp.coalesce(1).write.mode("overwrite").partitionBy("snapshot_date").parquet(
                (stage / "gold/product_affiliate").as_posix())
            gs.coalesce(1).write.mode("overwrite").partitionBy("snapshot_date").parquet(
                (stage / "gold/category_label_summary").as_posix())

        with step("quality_gate"):
            gates, rows = quality_gates(spark, stage, input_rows)
            rec["quality_gates"], rec["rows"] = gates, rows
            failed = [g["id"] for g in gates if not g["pass"]]
            if failed:
                rec["status"], rec["error"] = "QUALITY_FAILED", f"quality gate failed: {failed} – not published"
                return rec

        with step("publish"):
            rec["published"] = publish(stage, lake, tiki.ingest_date)
            meta = lake / "_meta"
            meta.mkdir(parents=True, exist_ok=True)
            snap = {"snapshot_date": tiki.ingest_date, "pipeline_run_id": run_id,
                    "published_utc": datetime.now(timezone.utc).isoformat(), **rec["snapshot"], "rows": rows}
            (meta / "runs").mkdir(exist_ok=True)
            (meta / "runs" / f"{run_id}.json").write_text(json.dumps(snap, ensure_ascii=False, indent=2), "utf-8")
            tmp = meta / "latest.json.tmp"
            tmp.write_text(json.dumps(snap, ensure_ascii=False, indent=2), "utf-8")
            os.replace(tmp, meta / "latest.json")  # commit marker (atomic rename)

        if not args.skip_serving:
            with step("serving"):
                import serve_query
                res = serve_query.run_all(spark, lake, tiki.ingest_date, args.serving_out)
                rec["serving"] = {k: {"rows": len(v["rows"]), "path": v.get("path")} for k, v in res.items()}

        rec["status"] = "SUCCESS"
        snap_dt = datetime.fromisoformat(tiki.manifest["ingest_ended_utc"])
        rec["freshness_hours"] = round((datetime.now(timezone.utc) - snap_dt).total_seconds() / 3600, 1)
        return rec
    except Exception as exc:  # lỗi input/config/runtime → không publish gì
        rec["status"] = "FAILED"
        rec["error"] = f"{type(exc).__name__}: {str(exc).splitlines()[0][:400]}"
        rec["traceback_tail"] = traceback.format_exc().splitlines()[-3:]
        return rec
    finally:
        if spark is not None:
            spark.stop()
        if stage.exists():
            shutil.rmtree(stage, ignore_errors=True)
        try:
            (lake / "_staging").rmdir()
        except OSError:
            pass
        rec["ended_utc"] = datetime.now(timezone.utc).isoformat()
        rec["runtime_sec"] = round(time.perf_counter() - t_all, 3)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw-root", default=str(RAW_ROOT))
    ap.add_argument("--lake-root", default=str(DEFAULT_LAKE))
    ap.add_argument("--tiki-run", default=None, help="run_id Tiki (mặc định: run _SUCCESS mới nhất)")
    ap.add_argument("--trends-run", default=None, help="run_id Google Trends (mặc định: mới nhất)")
    ap.add_argument("--shuffle-partitions", type=int, default=8, help="giữ tối ưu E02 của Đồ án 4")
    ap.add_argument("--master", default="local[2]")
    ap.add_argument("--log-file", default=str(DEFAULT_LOG))
    ap.add_argument("--serving-out", default=str(PROJECT_ROOT / "reports" / "serving"))
    ap.add_argument("--skip-serving", action="store_true")
    args = ap.parse_args(argv)

    rec = run(args)
    log = Path(args.log_file)
    log.parent.mkdir(parents=True, exist_ok=True)
    with open(log, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    brief = {k: rec.get(k) for k in ("run_id", "status", "snapshot", "rows", "runtime_sec", "stage_sec", "error")}
    print(json.dumps(brief, ensure_ascii=False, indent=2))
    return {"SUCCESS": 0, "QUALITY_FAILED": 3}.get(rec["status"], 1)


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    raise SystemExit(main())
