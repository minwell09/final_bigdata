"""Đồ án 5 – Benchmark lưu trữ: CSV vs Parquet vs Parquet partitioned (cùng dữ liệu Silver logic).

    python src/run_storage_benchmark_cp5.py --scale 2000 --runs 5

Dataset: silver/products đã publish (586 sản phẩm thật) nhân bản có kiểm soát ×scale, mỗi bản sao gán
snapshot_date lùi dần trong DAYS ngày → mô phỏng lịch sử snapshot hằng ngày (~1.17M dòng / 30 ngày).
Mỗi bản sao: product_id' = product_id×10000+replica_idx, giá ±10%, quantity_sold/review_count cộng nhiễu
tất định (xxhash64) → dữ liệu không trùng lặp y hệt. Khóa: (snapshot_date, product_id). Cùng schema cho cả 3 layout (CSV đọc bằng schema tường minh).

Protocol: cùng snapshot, schema, query, Spark config (local[2], 2g, shuffle=8, AQE off), cùng máy.
  1 warm-up / layout / query (không tính) → R vòng đo, thứ tự layout xoay vòng mỗi vòng.
  Mỗi lần đo = tạo DataFrame mới từ đĩa + chạy query + collect() (action thật). Không cache.
  Sau đo: so sánh kết quả 3 layout (phải giống hệt) + lưu explain("formatted").
Output: reports/cp5/storage_benchmark.csv | storage_benchmark_summary.json | explain_*.txt | storage_benchmark.png
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import shutil
import statistics
import time
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from common import PROJECT_ROOT
from lakehouse import data_files
from run_pipeline import DEFAULT_LAKE, build_spark, git_commit

BENCH = PROJECT_ROOT / "data" / "benchmark_cp5"
OUT = PROJECT_ROOT / "reports" / "cp5"
DAYS = 30
LAYOUTS = ["csv", "parquet", "parquet_part"]

QUERIES = {
    # Truy vấn serving điển hình: KPI theo danh mục của MỘT ngày snapshot (lọc theo partition key)
    "q_day_category_kpi": lambda df, day: (
        df.filter(F.col("snapshot_date") == F.lit(day).cast("date"))
        .groupBy("category_id")
        .agg(F.count("*").alias("items"), F.sum(F.col("price_vnd") * F.col("quantity_sold")).alias("gmv_vnd"))
        .orderBy("category_id")),
    # Truy vấn phân tích toàn lịch sử: chỉ cần 3 cột → lợi thế column pruning của Parquet
    "q_all_category_kpi": lambda df, day: (
        df.groupBy("category_id")
        .agg(F.count("*").alias("items"), F.sum(F.col("price_vnd") * F.col("quantity_sold")).alias("gmv_vnd"))
        .orderBy("category_id")),
}


def prepare(spark, scale: int, lake: Path) -> tuple[str, object]:
    silver = spark.read.parquet((lake / "silver/products").as_posix())
    base_day = silver.agg(F.max("snapshot_date")).first()[0]
    src = silver.filter(F.col("snapshot_date") == F.lit(base_day))
    reps = spark.range(scale).withColumnRenamed("id", "replica_idx")
    scaled = (src.drop("snapshot_date").crossJoin(reps)
              .withColumn("snapshot_date", F.date_sub(F.lit(base_day), (F.col("replica_idx") % DAYS).cast("int")))
              .withColumn("replica_idx", F.col("replica_idx").cast("int"))
              # Biến thiên tất định / bản sao → tránh nén ảo do dòng giống hệt nhau (xem giới hạn trong README)
              .withColumn("product_id", F.col("product_id") * 10000 + F.col("replica_idx"))
              .withColumn("price_vnd", (F.col("price_vnd") * (90 + F.pmod(F.xxhash64("product_id"), F.lit(21)))
                                        / 100).cast("bigint"))
              .withColumn("quantity_sold", F.col("quantity_sold") + F.pmod(F.xxhash64("product_id", F.lit("q")), F.lit(500)))
              .withColumn("review_count", F.col("review_count") + F.pmod(F.xxhash64("product_id", F.lit("r")), F.lit(50))))
    cols = ["snapshot_date"] + [c for c in scaled.columns if c != "snapshot_date"]
    scaled = scaled.select(*cols)
    if BENCH.exists():
        shutil.rmtree(BENCH)
    scaled.repartition(8).write.option("header", True).csv((BENCH / "csv").as_posix())
    scaled.repartition(8).write.parquet((BENCH / "parquet").as_posix())
    scaled.repartition("snapshot_date").write.partitionBy("snapshot_date").parquet((BENCH / "parquet_part").as_posix())
    return str(base_day), scaled.schema


def reader(spark, layout: str, schema):
    p = (BENCH / layout).as_posix()
    if layout == "csv":
        return spark.read.option("header", True).schema(schema).csv(p)
    return spark.read.parquet(p)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=int, default=2000)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--lake-root", default=str(DEFAULT_LAKE))
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)

    spark = build_spark(8, "local[2]")
    t = time.perf_counter()
    day, schema = prepare(spark, args.scale, Path(args.lake_root))
    prep_sec = round(time.perf_counter() - t, 2)

    storage = {}
    for lay in LAYOUTS:
        files = data_files(BENCH / lay)
        storage[lay] = {"bytes": sum(f.stat().st_size for f in files), "files": len(files),
                        "avg_file_kb": round(sum(f.stat().st_size for f in files) / max(1, len(files)) / 1024, 1)}
    total_rows = reader(spark, "parquet", schema).count()

    rows_out, results, plans = [], {}, {}
    for qname, q in QUERIES.items():
        for lay in LAYOUTS:  # warm-up (không tính)
            results[(qname, lay)] = [r.asDict() for r in q(reader(spark, lay, schema), day).collect()]
            buf = io.StringIO()
            with redirect_stdout(buf):
                q(reader(spark, lay, schema), day).explain("formatted")
            plans[(qname, lay)] = buf.getvalue()
            (OUT / f"explain_{qname}_{lay}.txt").write_text(buf.getvalue(), "utf-8")
        for i in range(args.runs):
            order = LAYOUTS[i % 3:] + LAYOUTS[:i % 3]  # xoay vòng thứ tự
            for lay in order:
                spark.catalog.clearCache()
                t0 = time.perf_counter()
                q(reader(spark, lay, schema), day).collect()
                sec = time.perf_counter() - t0
                rows_out.append({"query": qname, "layout": lay, "run": i + 1, "order_pos": order.index(lay) + 1,
                                 "runtime_sec": round(sec, 4), "bytes": storage[lay]["bytes"],
                                 "files": storage[lay]["files"]})
                print(f"{qname:20s} {lay:13s} run{i+1} {sec:.3f}s", flush=True)
    spark.stop()

    with open(OUT / "storage_benchmark.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows_out[0].keys()))
        w.writeheader()
        w.writerows(rows_out)

    summary = {"generated_utc": datetime.now(timezone.utc).isoformat(), "git_commit": git_commit(),
               "dataset": {"source": "silver/products (Tiki snapshot thật) × scale", "scale": args.scale,
                           "days": DAYS, "rows": total_rows, "filter_day": day, "prepare_sec": prep_sec},
               "env": {"spark": "3.5.3", "master": "local[2]", "driver_memory": "2g", "shuffle_partitions": 8,
                       "aqe": False, "parquet_codec": "snappy", "csv": "header, không nén, schema tường minh",
                       "runs_per_layout": args.runs, "warmup": 1, "order": "xoay vòng", "cache": "không"},
               "storage": storage,
               "storage_saving_pct": {l: round((storage["csv"]["bytes"] - storage[l]["bytes"]) / storage["csv"]["bytes"] * 100, 2)
                                      for l in ("parquet", "parquet_part")},
               "queries": {}}
    for qname in QUERIES:
        q = {}
        for lay in LAYOUTS:
            runs = [r["runtime_sec"] for r in rows_out if r["query"] == qname and r["layout"] == lay]
            q[lay] = {"runs_sec": runs, "median_sec": round(statistics.median(runs), 4)}
        for lay in ("parquet", "parquet_part"):
            q[lay]["speedup_vs_csv"] = round(q["csv"]["median_sec"] / q[lay]["median_sec"], 2)
        same = results[(qname, "csv")] == results[(qname, "parquet")] == results[(qname, "parquet_part")]
        q["result_identical"] = same
        q["result"] = results[(qname, "parquet")]
        plan_part = plans[(qname, "parquet_part")]
        q["parquet_part_partition_filters"] = next(
            (ln.strip() for ln in plan_part.splitlines() if "PartitionFilters" in ln), None)
        q["parquet_read_schema"] = next(
            (ln.strip() for ln in plans[(qname, "parquet")].splitlines() if "ReadSchema" in ln), None)
        summary["queries"][qname] = q
    (OUT / "storage_benchmark_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str), "utf-8")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, axes = plt.subplots(1, 3, figsize=(13, 3.8))
        names = {"csv": "CSV", "parquet": "Parquet", "parquet_part": "Parquet\n(partition ngày)"}
        colors = ["#9aa5b1", "#3b82f6", "#10b981"]
        axes[0].bar([names[l] for l in LAYOUTS], [storage[l]["bytes"] / 2**20 for l in LAYOUTS], color=colors)
        axes[0].set_title("Dung lượng (MB)")
        for ax, qname, title in ((axes[1], "q_day_category_kpi", "Query 1 ngày – median (s)"),
                                 (axes[2], "q_all_category_kpi", "Query toàn lịch sử – median (s)")):
            ax.bar([names[l] for l in LAYOUTS], [summary["queries"][qname][l]["median_sec"] for l in LAYOUTS], color=colors)
            ax.set_title(title)
        for ax in axes:
            for p in ax.patches:
                ax.annotate(f"{p.get_height():.2f}", (p.get_x() + p.get_width() / 2, p.get_height()),
                            ha="center", va="bottom", fontsize=9)
            ax.spines[["top", "right"]].set_visible(False)
        fig.suptitle(f"CP5 storage benchmark – {total_rows:,} dòng, local[2], {args.runs} lần đo/median")
        fig.tight_layout()
        fig.savefig(OUT / "storage_benchmark.png", dpi=130)
    except ImportError:
        pass

    print(json.dumps({k: summary[k] for k in ("storage", "storage_saving_pct")}, indent=2))
    for qname, q in summary["queries"].items():
        print(qname, {l: q[l]["median_sec"] for l in LAYOUTS}, "identical:", q["result_identical"])
    return 0 if all(q["result_identical"] for q in summary["queries"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
