"""Đồ án 6 – Integration / end-to-end tests T01–T06 (chạy pipeline thật bằng subprocess).

    python tests/run_integration_tests.py
Kết quả: reports/test-results.csv, reports/tests/pipeline_runs_test.jsonl, reports/tests/T0x_*.json

Sandbox: data/test_runs/<ts>/ (raw copy + lake riêng) → không động vào data/raw và data/lake thật.
Kiểm tra bằng pandas/pyarrow đọc Parquet (độc lập với Spark) + tính expected bằng Python thuần.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from lake_checks import checksum, read  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
FIXTURE = ROOT / "tests" / "fixtures" / "raw"
REPORTS = ROOT / "reports"
EVID = REPORTS / "tests"
STAMP = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
SANDBOX = ROOT / "data" / "test_runs" / STAMP
LOG = EVID / "pipeline_runs_test.jsonl"
RESULTS: list[dict] = []


# ----------------------------------------------------------------------------- helpers
def pipeline(raw: Path, lake: Path, *extra: str) -> tuple[int, dict]:
    cmd = [PY, str(ROOT / "src" / "run_pipeline.py"), "--raw-root", str(raw), "--lake-root", str(lake),
           "--log-file", str(LOG), "--serving-out", str(lake.parent / "serving" / lake.name), *extra]
    p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    last = json.loads(LOG.read_text("utf-8").strip().splitlines()[-1])
    return p.returncode, last


def record(tid, name, expected, actual, ok, evidence, t0, blocked=None):
    status = "BLOCKED" if blocked else ("PASS" if ok else "FAIL")
    RESULTS.append({"id": tid, "test": name, "expected": expected, "actual": blocked or actual,
                    "status": status, "evidence": evidence, "duration_sec": round(time.perf_counter() - t0, 2)})
    print(f"[{status}] {tid} {name}\n        expected: {expected}\n        actual  : {blocked or actual}", flush=True)


def save_evidence(name: str, obj) -> str:
    EVID.mkdir(parents=True, exist_ok=True)
    p = EVID / name
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), "utf-8")
    return str(p.relative_to(ROOT))


def expected_fixture() -> dict:
    """Tính expected cho fixture bằng Python thuần theo đúng công thức đã công bố (Gold contract)."""
    def score(sold, rating, discount, interest=40.0):
        s = round(min(40.0, math.log1p(sold) * 5.0), 4) + round(rating * 4.0, 4) \
            + round(min(15.0, discount * 0.3), 4) + round(interest * 0.25, 4)
        s = round(s, 4)
        lbl = "HOT" if s >= 65 else "RISING" if s >= 45 else "STABLE" if s >= 25 else "COLD"
        return s, lbl
    prods = {1001: (1789, 100000, 1000, 5.0, 50), 1002: (1789, 200000, 100, 4.0, 10),
             1003: (1520, 50000, 0, 0.0, 0), 1004: (1520, 150000, 20, 3.0, 0)}
    out = {}
    for pid, (cat, price, sold, rating, disc) in prods.items():
        s, lbl = score(sold, rating, disc)
        out[pid] = {"category_id": cat, "trend_score": s, "label": lbl, "gmv": price * sold}
    return out


# ----------------------------------------------------------------------------- tests
def main() -> int:
    subprocess.run([PY, str(ROOT / "tests" / "build_fixture.py")], check=True, capture_output=True)
    SANDBOX.mkdir(parents=True, exist_ok=True)
    EVID.mkdir(parents=True, exist_ok=True)
    if LOG.exists():
        LOG.unlink()
    raw = SANDBOX / "raw"
    shutil.copytree(FIXTURE, raw)
    lake = SANDBOX / "lake_fixture"
    exp = expected_fixture()

    # T01 – Happy path ------------------------------------------------------
    t0 = time.perf_counter()
    rc, log1 = pipeline(raw, lake)
    gp = read(lake, "gold/product_affiliate")
    got = {int(r.product_id): (r.affiliate_label, round(float(r.trend_score), 4), int(r.gmv_proxy_vnd))
           for r in gp.itertuples()}
    want = {pid: (e["label"], e["trend_score"], e["gmv"]) for pid, e in exp.items()}
    serving = json.loads((SANDBOX / "serving" / lake.name / "top_categories_2026-12-01.json").read_text("utf-8"))
    serv = {r["category_id"]: r["hot_rising_gmv_vnd"] for r in serving["rows"]}
    serv_want = {}
    for e in exp.values():
        if e["label"] in ("HOT", "RISING"):
            serv_want[e["category_id"]] = serv_want.get(e["category_id"], 0) + e["gmv"]
    ok = rc == 0 and got == want and serv == serv_want and sum(v[2] for v in got.values()) == 123_000_000
    t01_sum = checksum(lake)
    record("T01", "Happy path (fixture, kết quả biết trước)",
           f"exit=0; silver=4; labels/score/gmv={want}; total_gmv=123000000; serving={serv_want}",
           f"exit={rc}; silver={len(gp)}; got={got}; total_gmv={sum(v[2] for v in got.values())}; serving={serv}",
           ok, save_evidence("T01_happy_path.json", {"log": log1, "gold": gp.to_dict("records"),
                                                     "serving": serving, "checksum": t01_sum}), t0)

    # T02 – Data quality ----------------------------------------------------
    t0 = time.perf_counter()
    rej = read(lake, "silver/products_rejected")
    silver = read(lake, "silver/products")
    reasons = rej["reject_reason"].value_counts().to_dict() if not rej.empty else {}
    want_r = {"duplicate_key": 1, "invalid_price": 1, "invalid_rating": 1, "null_product_id": 1}
    bad_in_silver = set(silver["product_id"]) & {1005, 1006}
    ok = reasons == want_r and not bad_in_silver and silver["product_id"].is_unique \
        and silver["product_id"].notna().all()
    record("T02", "Data quality: null / trùng / sai quy tắc bị cách ly",
           f"rejected={want_r}; silver key unique; 1005,1006 không vào silver",
           f"rejected={reasons}; unique={silver['product_id'].is_unique}; leaked={sorted(bad_in_silver)}",
           ok, save_evidence("T02_quality.json", {"rejected": rej.to_dict("records"),
                                                  "gates": log1.get("quality_gates")}), t0)

    # T03 – Reconciliation trên snapshot THẬT --------------------------------
    t0 = time.perf_counter()
    real_raw = ROOT / "data" / "raw"
    real_runs = sorted(p for p in (real_raw / "tiki_products").glob("ingest_date=*/run_*") if (p / "_SUCCESS").exists())
    if not real_runs:
        record("T03", "Reconciliation Bronze→Silver→Gold→Serving (snapshot thật)", "-", "-", False,
               "-", t0, blocked="BLOCKED: chưa có data/raw (chạy ingest hoặc giải nén raw snapshot)")
    else:
        lake_real = SANDBOX / "lake_real"
        rc, log3 = pipeline(real_raw, lake_real)
        # Độc lập: đếm trực tiếp từ JSON raw bằng Python
        n_in, ids, gmv = 0, set(), 0
        for f in sorted(real_runs[-1].glob("cat=*_page=*.json")):
            for p in json.loads(f.read_text("utf-8"))["data"]:
                n_in += 1
                if p.get("id") is not None and (p.get("price") or 0) > 0 and p["id"] not in ids:
                    ids.add(p["id"])
                    gmv += int(p["price"]) * int((p.get("quantity_sold") or {}).get("value") or 0)
        s = read(lake_real, "silver/products")
        r = read(lake_real, "silver/products_rejected")
        g = read(lake_real, "gold/product_affiliate")
        gs = read(lake_real, "gold/category_label_summary")
        snap = log3.get("snapshot", {}).get("snapshot_date")
        top = json.loads((SANDBOX / "serving" / lake_real.name / f"top_categories_{snap}.json").read_text("utf-8"))
        hr = g[g.affiliate_label.isin(["HOT", "RISING"])].groupby("category_id")["gmv_proxy_vnd"].sum()
        serv_ok = all(int(hr[row["category_id"]]) == row["hot_rising_gmv_vnd"] for row in top["rows"])
        serv_ok &= [row["category_id"] for row in top["rows"]] == list(hr.sort_values(ascending=False).index[:5])
        ok = (rc == 0 and n_in == len(s) + len(r) and len(s) == len(ids) == len(g)
              and int(s.price_vnd.mul(s.quantity_sold).sum()) == gmv == int(gs.gmv_proxy_vnd.sum())
              == int(g.gmv_proxy_vnd.sum()) and int(gs.item_count.sum()) == len(s) and serv_ok)
        record("T03", "Reconciliation Bronze→Silver→Gold→Serving (snapshot thật)",
               f"raw_records={n_in}=silver+rejected; silver=gold={len(ids)}; gmv={gmv} ở mọi tầng; serving khớp Gold",
               f"exit={rc}; silver={len(s)}; rejected={len(r)}; gold={len(g)}; summary_items={int(gs.item_count.sum())}; "
               f"gmv silver/gold_sum/gold_prod={int(s.price_vnd.mul(s.quantity_sold).sum())}/{int(gs.gmv_proxy_vnd.sum())}"
               f"/{int(g.gmv_proxy_vnd.sum())}; serving_match={serv_ok}",
               ok, save_evidence("T03_reconciliation.json", {"log": log3, "serving": top,
                                                             "independent_raw": {"records": n_in, "unique_valid": len(ids), "gmv": gmv}}), t0)

    # T04 – Rerun cùng snapshot ---------------------------------------------
    t0 = time.perf_counter()
    files_before = sorted(p.relative_to(lake).parent.as_posix() for p in lake.rglob("*.parquet"))
    rc, log4 = pipeline(raw, lake)
    t04_sum = checksum(lake)
    files_after = sorted(p.relative_to(lake).parent.as_posix() for p in lake.rglob("*.parquet"))
    n_silver = len(read(lake, "silver/products"))
    ok = rc == 0 and t04_sum == t01_sum and n_silver == 4 and files_before == files_after
    record("T04", "Rerun cùng snapshot – idempotent, không nhân đôi",
           f"exit=0; silver vẫn 4 dòng; checksum logic = T01 ({t01_sum[:12]}); cùng layout partition",
           f"exit={rc}; silver={n_silver}; checksum={t04_sum[:12]}; parquet_files {len(files_before)}→{len(files_after)}",
           ok, save_evidence("T04_rerun.json", {"run1": log1["run_id"], "run2": log4["run_id"],
                                                "checksum_run1": t01_sum, "checksum_run2": t04_sum,
                                                "files": files_after}), t0)

    # T05 – Fault (sandbox) -------------------------------------------------
    t0 = time.perf_counter()
    latest_before = (lake / "_meta" / "latest.json").read_text("utf-8")
    faults = {}
    rc_a, la = pipeline(SANDBOX / "raw_does_not_exist", lake)
    faults["missing_input"] = (rc_a, la["status"], la.get("error"))
    rc_b, lb = pipeline(raw, lake, "--tiki-run", "run_19990101T000000000000Z")
    faults["bad_config_run_id"] = (rc_b, lb["status"], lb.get("error"))
    victim = next((raw / "tiki_products").rglob("cat=1789_page=1.json"))
    backup = victim.read_bytes()
    victim.write_bytes(backup.replace(b"100000", b"999999", 1))  # dữ liệu bị sửa sau ingest
    rc_c, lc = pipeline(raw, lake)
    faults["corrupted_bronze"] = (rc_c, lc["status"], lc.get("error"))
    unchanged = checksum(lake) == t01_sum and (lake / "_meta" / "latest.json").read_text("utf-8") == latest_before
    ok = all(v[0] == 1 and v[1] == "FAILED" for v in faults.values()) and unchanged \
        and not (lake / "_staging").exists()
    record("T05", "Fault: thiếu input / config sai / bronze bị sửa",
           "3 ca exit=1 status=FAILED, log lỗi rõ; output đã publish giữ nguyên (checksum, latest.json); không còn staging",
           f"{ {k: (v[0], v[1]) for k, v in faults.items()} }; output_unchanged={unchanged}",
           ok, save_evidence("T05_fault.json", {k: {"exit": v[0], "status": v[1], "error": v[2]}
                                                for k, v in faults.items()} | {"output_unchanged": unchanged}), t0)

    # T06 – Recovery --------------------------------------------------------
    t0 = time.perf_counter()
    victim.write_bytes(backup)  # khôi phục input
    rc, log6 = pipeline(raw, lake)
    t06_sum = checksum(lake)
    ok = rc == 0 and log6["status"] == "SUCCESS" and t06_sum == t01_sum
    record("T06", "Recovery: khôi phục input rồi chạy lại",
           f"exit=0; SUCCESS; checksum = T01 ({t01_sum[:12]})",
           f"exit={rc}; status={log6['status']}; checksum={t06_sum[:12]}",
           ok, save_evidence("T06_recovery.json", {"log": log6, "checksum": t06_sum}), t0)

    # ------------------------------------------------------------------------
    out = REPORTS / "test-results.csv"
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(RESULTS[0].keys()))
        w.writeheader()
        w.writerows(RESULTS)
    summary = {s: sum(r["status"] == s for r in RESULTS) for s in ("PASS", "FAIL", "BLOCKED")}
    print(f"\n{summary} → {out.relative_to(ROOT)}")
    shutil.rmtree(SANDBOX, ignore_errors=True)
    return 0 if summary["FAIL"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
