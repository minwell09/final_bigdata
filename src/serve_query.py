"""Serving layer (Spark SQL trên bảng Gold đã publish).

Người dùng: team affiliate marketing.
  Q1 top_categories : Top 5 danh mục theo GMV proxy của nhóm sản phẩm HOT + RISING trong 1 snapshot
                      → nên dồn ngân sách link affiliate vào danh mục nào?
  Q2 top_products   : Top 10 sản phẩm HOT/RISING theo trend_score trong 1 danh mục
                      → danh sách sản phẩm cần gắn link affiliate.

    python src/serve_query.py                                  # snapshot trong _meta/latest.json
    python src/serve_query.py --snapshot 2026-10-23 --category 1520
Output: reports/serving/<query>_<snapshot>.csv + .json (kèm đơn vị, filter, snapshot, thời điểm sinh).
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from common import PROJECT_ROOT

Q1_TOP_CATEGORIES = """
SELECT category_id, category_name,
       SUM(item_count)                                   AS hot_rising_items,
       SUM(total_sold)                                   AS hot_rising_sold,
       SUM(gmv_proxy_vnd)                                AS hot_rising_gmv_vnd,
       ROUND(SUM(gmv_proxy_vnd) / 1e9, 3)                AS hot_rising_gmv_billion_vnd
FROM gold_category_label_summary
WHERE snapshot_date = DATE'{snapshot}' AND affiliate_label IN ('HOT', 'RISING')
GROUP BY category_id, category_name
ORDER BY hot_rising_gmv_vnd DESC, category_id
LIMIT 5
"""

Q2_TOP_PRODUCTS = """
SELECT product_id, product_name, price_vnd, quantity_sold, trend_score, affiliate_label
FROM gold_product_affiliate
WHERE snapshot_date = DATE'{snapshot}' AND category_id = {category}
  AND affiliate_label IN ('HOT', 'RISING')
ORDER BY trend_score DESC, product_id
LIMIT 10
"""

QUERIES = {
    "top_categories": {"sql": Q1_TOP_CATEGORIES, "units": {"hot_rising_gmv_vnd": "VND (price × quantity_sold)",
                                                           "hot_rising_sold": "sản phẩm đã bán (lũy kế Tiki)"}},
    "top_products": {"sql": Q2_TOP_PRODUCTS, "units": {"price_vnd": "VND", "trend_score": "điểm 0–100"}},
}


def register_views(spark, lake: Path) -> None:
    for t in ("gold/product_affiliate", "gold/category_label_summary"):
        spark.read.parquet((lake / t).as_posix()).createOrReplaceTempView(t.replace("/", "_"))


def run_query(spark, name: str, snapshot: str, category: int | None = None) -> dict:
    sql = QUERIES[name]["sql"].format(snapshot=snapshot, category=category)
    df = spark.sql(sql)
    rows = [r.asDict() for r in df.collect()]
    for r in rows:
        for k, v in r.items():
            if hasattr(v, "isoformat"):
                r[k] = v.isoformat()
    return {"query": name, "snapshot_date": snapshot,
            "filter": {"snapshot_date": snapshot, "category_id": category,
                       "affiliate_label": ["HOT", "RISING"]},
            "units": QUERIES[name]["units"], "sql": " ".join(sql.split()),
            "generated_utc": datetime.now(timezone.utc).isoformat(), "rows": rows}


def save(result: dict, out_dir: Path) -> str:
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"{result['query']}_{result['snapshot_date']}"
    (out_dir / f"{stem}.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), "utf-8")
    if result["rows"]:
        with open(out_dir / f"{stem}.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(result["rows"][0].keys()))
            w.writeheader()
            w.writerows(result["rows"])
    return str((out_dir / f"{stem}.json").relative_to(PROJECT_ROOT)) if out_dir.is_relative_to(PROJECT_ROOT) \
        else str(out_dir / f"{stem}.json")


def run_all(spark, lake: Path, snapshot: str, out_dir: str | Path | None, category: int | None = None) -> dict:
    register_views(spark, lake)
    res = {"top_categories": run_query(spark, "top_categories", snapshot)}
    if category is None:
        category = res["top_categories"]["rows"][0]["category_id"] if res["top_categories"]["rows"] else 0
    res["top_products"] = run_query(spark, "top_products", snapshot, category)
    if out_dir:
        for r in res.values():
            r["path"] = save(r, Path(out_dir))
    return res


def main() -> int:
    from run_pipeline import DEFAULT_LAKE, build_spark

    ap = argparse.ArgumentParser()
    ap.add_argument("--lake-root", default=str(DEFAULT_LAKE))
    ap.add_argument("--snapshot", default=None)
    ap.add_argument("--category", type=int, default=None)
    ap.add_argument("--out", default=str(PROJECT_ROOT / "reports" / "serving"))
    args = ap.parse_args()
    lake = Path(args.lake_root)
    latest = lake / "_meta" / "latest.json"
    if args.snapshot is None:
        if not latest.exists():
            print(f"Chưa có snapshot publish ({latest}). Chạy src/run_pipeline.py trước.", file=sys.stderr)
            return 1
        args.snapshot = json.loads(latest.read_text("utf-8"))["snapshot_date"]
    spark = build_spark(8, "local[2]")
    try:
        res = run_all(spark, lake, args.snapshot, args.out, args.category)
        for r in res.values():
            print(f"\n== {r['query']} | snapshot={r['snapshot_date']} | filter={r['filter']}")
            for row in r["rows"]:
                print("  ", row)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
