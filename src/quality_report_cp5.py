"""Đồ án 5 – Quality report + rerun evidence trên snapshot thật (lake chính data/lake).

    python src/quality_report_cp5.py
1. Chạy pipeline lần 1 (cùng snapshot) → checksum logic từng bảng, row count.
2. Chạy lại lần 2 cùng snapshot → so sánh checksum, row count, số file (không nhân đôi).
3. Serving: tính lại Top 5 danh mục trực tiếp từ Gold bằng pandas, so với output serving theo khóa.
Output: reports/cp5/quality_report.json + quality_report.md
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from common import PROJECT_ROOT
from lake_checks import TABLE_KEYS, read, table_checksum
from run_pipeline import DEFAULT_LAKE, DEFAULT_LOG

OUT = PROJECT_ROOT / "reports" / "cp5"


def run_once(lake: Path) -> dict:
    p = subprocess.run([sys.executable, str(PROJECT_ROOT / "src" / "run_pipeline.py"), "--lake-root", str(lake)],
                       cwd=PROJECT_ROOT, capture_output=True, text=True)
    rec = json.loads(DEFAULT_LOG.read_text("utf-8").strip().splitlines()[-1])
    rec["exit_code"] = p.returncode
    rec["tables"] = {t: {"rows": len(read(lake, t)), "checksum": table_checksum(lake, t)[:16],
                         "files": len(list((lake / t).rglob("*.parquet")))} for t in TABLE_KEYS}
    return rec


def main() -> int:
    lake = Path(DEFAULT_LAKE)
    OUT.mkdir(parents=True, exist_ok=True)
    r1 = run_once(lake)
    r2 = run_once(lake)
    rerun_same = r1["tables"] == r2["tables"]

    snap = r2["snapshot"]["snapshot_date"]
    gp = read(lake, "gold/product_affiliate")
    gp = gp[gp.snapshot_date == snap]
    hr = (gp[gp.affiliate_label.isin(["HOT", "RISING"])].groupby("category_id")["gmv_proxy_vnd"].sum()
          .sort_values(ascending=False).head(5))
    serving = json.loads((PROJECT_ROOT / "reports" / "serving" / f"top_categories_{snap}.json").read_text("utf-8"))
    serv = {r["category_id"]: r["hot_rising_gmv_vnd"] for r in serving["rows"]}
    serving_match = serv == {int(k): int(v) for k, v in hr.items()} and list(serv) == [int(k) for k in hr.index]

    report = {
        "snapshot": r2["snapshot"],
        "runs": [{k: r[k] for k in ("run_id", "status", "exit_code", "runtime_sec", "rows", "tables")} for r in (r1, r2)],
        "quality_gates": r2["quality_gates"],
        "rerun": {"identical_logical_data": rerun_same,
                  "policy": "overwrite theo partition snapshot_date (dynamic) → cùng snapshot không nhân đôi"},
        "serving_vs_gold": {"match": serving_match, "serving": serv, "gold_recomputed": {int(k): int(v) for k, v in hr.items()}},
    }
    # Evidence dữ liệu: tree thư mục + schema + sample rows
    tree = []
    for f in sorted(lake.rglob("*")):
        if f.is_file() and f.suffix != ".crc" and "_meta/runs" not in f.as_posix():
            tree.append(f"{f.relative_to(lake.parent).as_posix()}  ({f.stat().st_size:,} B)")
    (OUT / "lake_tree.txt").write_text("\n".join(tree) + "\n", "utf-8")
    samples = OUT / "samples"
    samples.mkdir(exist_ok=True)
    schemas = {}
    for t in TABLE_KEYS:
        df = read(lake, t)
        schemas[t] = {c: str(dt) for c, dt in df.dtypes.items()}
        if not df.empty:
            df.sort_values(TABLE_KEYS[t]).head(5).to_csv(samples / f"{t.replace('/', '__')}.csv", index=False)
    report["schemas_pandas"] = schemas
    (OUT / "quality_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), "utf-8")

    md = [f"# Quality report – Checkpoint 5 (snapshot {snap})", "",
          f"Tiki run `{r2['snapshot']['tiki_run']}` · Trends run `{r2['snapshot']['trends_run']}`", "",
          "| Gate | Kiểm tra | Expected | Actual | Kết quả |", "|---|---|---|---|---|"]
    md += [f"| {g['id']} | {g['name']} | {g['expected']} | {g['actual']} | {'PASS' if g['pass'] else 'FAIL'} |"
           for g in r2["quality_gates"]]
    md += ["", "## Rerun cùng snapshot", "", "| Bảng | Run 1 rows / files / checksum | Run 2 rows / files / checksum |",
           "|---|---|---|"]
    for t in TABLE_KEYS:
        a, b = r1["tables"][t], r2["tables"][t]
        md.append(f"| {t} | {a['rows']} / {a['files']} / `{a['checksum']}` | {b['rows']} / {b['files']} / `{b['checksum']}` |")
    md += ["", f"→ Dữ liệu logic giống hệt: **{'PASS' if rerun_same else 'FAIL'}** "
               f"(run `{r1['run_id']}` vs `{r2['run_id']}`)", "",
           "## Serving vs Gold", "", f"Top 5 danh mục (serving) khớp tính lại từ Gold theo khóa: "
           f"**{'PASS' if serving_match else 'FAIL'}**"]
    (OUT / "quality_report.md").write_text("\n".join(md) + "\n", "utf-8")
    print("\n".join(md))
    ok = rerun_same and serving_match and all(g["pass"] for g in r2["quality_gates"]) and r2["exit_code"] == 0
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
