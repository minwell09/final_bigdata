"""Sinh fixture Bronze nhỏ có kết quả biết trước cho test T01–T06 (tất định, không gọi mạng).

    python tests/build_fixture.py      → tests/fixtures/raw/...

Tiki (8 bản ghi input):
  4 hợp lệ  : 1001 (HOT), 1002 (RISING) thuộc cat 1789; 1003 (COLD), 1004 (STABLE) thuộc cat 1520
  4 lỗi     : 1001 lặp lại (duplicate_key), 1005 price=-5 (invalid_price),
              1006 rating=7.5 (invalid_rating), id=null (null_product_id)
Google Trends: mọi keyword interest=40 trong 3 ngày đầy đủ + 1 ngày isPartial=True interest=100
  → avg_trend_interest = 40 (ngày partial bị loại) → trend_boost = 10.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent / "fixtures" / "raw"
DATE = "2026-12-01"
TIKI_RUN = "run_20261201T000000000000Z"
TRENDS_RUN = "run_20261201T000100000000Z"


def item(pid, name, price, sold, rating, discount, review=10):
    return {"id": pid, "name": name, "brand_name": "FixtureBrand", "price": price,
            "original_price": price, "discount_rate": discount, "rating_average": rating,
            "review_count": review, "quantity_sold": {"text": f"Đã bán {sold}", "value": sold}}


TIKI_FILES = {
    "cat=1789_page=1.json": [
        item(1001, "Fixture phone HOT", 100000, 1000, 5.0, 50),
        item(1002, "Fixture phone RISING", 200000, 100, 4.0, 10),
        item(1001, "Fixture phone HOT (duplicate)", 100000, 1000, 5.0, 50),
        item(None, "Fixture null id", 10000, 1, 4.0, 0),
    ],
    "cat=1520_page=1.json": [
        item(1003, "Fixture beauty COLD", 50000, 0, 0.0, 0, review=0),
        item(1004, "Fixture beauty STABLE", 150000, 20, 3.0, 0),
        item(1005, "Fixture negative price", -5, 3, 4.0, 0),
        item(1006, "Fixture bad rating", 90000, 3, 7.5, 0),
    ],
}

KEYWORDS = {"g1": ["kw phone a", "kw phone b"], "g2": ["kw beauty a", "kw beauty b"],
            "g3": ["kw home a"], "g4": ["kw fashion a"]}


def manifest(dataset, run, files):
    entries = []
    for name, data in files.items():
        entries.append({"file": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                        "records": 0, "duplicate_of_run": None})
    return {"run_id": run, "dataset": dataset, "status": "SUCCESS", "source": {"type": "fixture"},
            "params": {}, "ingest_started_utc": f"{DATE}T00:00:00+00:00",
            "ingest_ended_utc": f"{DATE}T00:00:05+00:00", "file_count": len(entries),
            "total_bytes": sum(e["bytes"] for e in entries), "total_records": 0, "files": entries,
            "errors": []}


def write_run(dataset, run, files):
    d = ROOT / dataset / f"ingest_date={DATE}" / run
    d.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (d / name).write_bytes(data)
    (d / "_manifest.json").write_text(json.dumps(manifest(dataset, run, files), indent=2), "utf-8")
    (d / "_SUCCESS").touch()


def main() -> int:
    if ROOT.exists():
        shutil.rmtree(ROOT)
    tiki = {n: json.dumps({"data": items}, ensure_ascii=False, indent=1).encode("utf-8")
            for n, items in TIKI_FILES.items()}
    write_run("tiki_products", TIKI_RUN, tiki)

    trends = {}
    for g, kws in KEYWORDS.items():
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(["date", *kws, "isPartial"])
        for day in ("2026-11-28", "2026-11-29", "2026-11-30"):
            w.writerow([day, *[40] * len(kws), "False"])
        w.writerow(["2026-12-01", *[100] * len(kws), "True"])
        trends[f"interest_over_time_{g}.csv"] = buf.getvalue().encode("utf-8")
    write_run("google_trends", TRENDS_RUN, trends)
    print("fixture written to", ROOT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
