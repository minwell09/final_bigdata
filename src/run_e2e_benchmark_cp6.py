"""Đồ án 6 – Benchmark end-to-end pipeline: baseline (shuffle.partitions=200) vs optimized (=8, E02 của ĐA4).

    python src/run_e2e_benchmark_cp6.py --runs 3
Mỗi lần đo = 1 lần chạy `run_pipeline.py` đầy đủ (JVM mới, Bronze check → Silver → Gold → gate → publish →
serving) trên cùng snapshot thật, lake riêng cho mỗi cấu hình. 1 warm-up/cấu hình (không tính), thứ tự
xoay vòng. Correctness: checksum logic của lake phải giống nhau giữa 2 cấu hình và giữa mọi lần chạy.
Output: reports/cp6/e2e_benchmark.csv, e2e_benchmark_summary.json, reports/cp6/pipeline_runs_bench.jsonl
"""
from __future__ import annotations

import argparse
import csv
import json
import shutil
import statistics
import subprocess
import sys
from pathlib import Path

from common import PROJECT_ROOT
from lake_checks import checksum
from run_pipeline import git_commit

OUT = PROJECT_ROOT / "reports" / "cp6"
WORK = PROJECT_ROOT / "data" / "test_runs" / "e2e_bench"
CONFIGS = {"baseline_sp200": 200, "optimized_sp8": 8}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if WORK.exists():
        shutil.rmtree(WORK)
    log = OUT / "pipeline_runs_bench.jsonl"
    if log.exists():
        log.unlink()

    def once(name: str) -> dict:
        lake = WORK / name
        p = subprocess.run([sys.executable, str(PROJECT_ROOT / "src" / "run_pipeline.py"), "--lake-root", str(lake),
                            "--shuffle-partitions", str(CONFIGS[name]), "--log-file", str(log),
                            "--serving-out", str(WORK / "serving" / name)],
                           cwd=PROJECT_ROOT, capture_output=True, text=True)
        rec = json.loads(log.read_text("utf-8").strip().splitlines()[-1])
        return {"exit": p.returncode, "rec": rec, "checksum": checksum(lake)}

    rows = []
    for name in CONFIGS:  # warm-up
        w = once(name)
        print(f"warm-up {name}: {w['rec']['runtime_sec']}s {w['rec']['status']}", flush=True)
    names = list(CONFIGS)
    for i in range(args.runs):
        order = names if i % 2 == 0 else names[::-1]
        for name in order:
            r = once(name)
            rec = r["rec"]
            rows.append({"config": name, "shuffle_partitions": CONFIGS[name], "run": i + 1,
                         "pipeline_run_id": rec["run_id"], "status": rec["status"], "exit_code": r["exit"],
                         "runtime_sec": rec["runtime_sec"], **{f"{k}_sec": v for k, v in rec["stage_sec"].items()},
                         "silver_rows": (rec.get("rows") or {}).get("silver_accepted"),
                         "logical_checksum": r["checksum"][:16]})
            print(f"{name} run{i+1}: {rec['runtime_sec']}s {rec['status']}", flush=True)

    with open(OUT / "e2e_benchmark.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

    summ = {"git_commit": git_commit(), "runs": args.runs, "warmup": 1, "env": "local[2], driver 2g, AQE off, JVM mới mỗi lần",
            "configs": {}}
    for name in CONFIGS:
        rs = [r for r in rows if r["config"] == name]
        tot = [r["runtime_sec"] for r in rs]
        summ["configs"][name] = {
            "runs_sec": tot, "median_sec": round(statistics.median(tot), 3),
            "median_stage_sec": {k[:-4]: round(statistics.median(r[k] for r in rs), 3)
                                 for k in rs[0] if k.endswith("_sec") and k != "runtime_sec"},
            "all_success": all(r["status"] == "SUCCESS" for r in rs)}
    b, o = summ["configs"]["baseline_sp200"], summ["configs"]["optimized_sp8"]
    summ["speedup"] = round(b["median_sec"] / o["median_sec"], 3)
    summ["delta_pct"] = round((o["median_sec"] - b["median_sec"]) / b["median_sec"] * 100, 2)
    summ["correctness_identical"] = len({r["logical_checksum"] for r in rows}) == 1
    summ["decision"] = "KEEP shuffle.partitions=8" if summ["speedup"] > 1 and summ["correctness_identical"] else "REVIEW"
    (OUT / "e2e_benchmark_summary.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), "utf-8")
    print(json.dumps(summ, ensure_ascii=False, indent=2))
    shutil.rmtree(WORK, ignore_errors=True)
    return 0 if summ["correctness_identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
