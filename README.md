# AI truy xuất xu hướng để gắn nhãn Affiliate cho sàn TMĐT

**Môn:** Dữ liệu lớn (BigData 2026) – **Đồ án 2 / Checkpoint 2:** Environment → Ingestion → Raw Storage
**Nhóm:** Trần Tấn Toàn (nhóm trưởng), Phạm Xuân Khoa, Hồ Tuấn Anh, Trần Thanh Lam

## 1. Bài toán
Hệ thống thu thập **tín hiệu xu hướng** (Google Trends) và **dữ liệu sản phẩm** trên sàn TMĐT (Tiki),
để ở các buổi sau dùng Spark xử lý → tính *trend score* → **gắn nhãn affiliate** (`HOT`, `RISING`,
`STABLE`, `COLD`) cho sản phẩm nên ưu tiên đặt link affiliate.

Checkpoint 2 chỉ làm phần: **dữ liệu thật được ingest và lưu an toàn vào raw storage có manifest**.

```
[Google Trends RSS] ─┐
[Google Trends API] ─┼─► src/ingest_*.py ─► data/raw/<dataset>/ingest_date=YYYY-MM-DD/run_<UTC>/ ─► Spark (verify)
[Tiki listing API ] ─┘        (Python)            + _manifest.json + _SUCCESS + metadata/ingest_log.jsonl
```

## 2. Cấu trúc repo
```
trend-affiliate-bigdata/
├─ README.md
├─ requirements.txt          # runtime: pyspark, pytrends, requests, pandas
├─ requirements-docs.txt     # chỉ để sinh báo cáo
├─ .env.example
├─ config/sources.json       # từ khoá, danh mục Tiki, tham số
├─ src/
│  ├─ env_check.py           # smoke test Spark
│  ├─ common.py              # run_id, path convention, manifest
│  ├─ ingest_trends_rss.py   # Google Trends Trending Now (RSS)
│  ├─ ingest_google_trends.py# Google Trends interest-over-time (pytrends)
│  ├─ ingest_tiki_products.py# Tiki product listing (JSON)
│  ├─ ingest_all.py          # chạy cả 3 nguồn
│  └─ verify_raw_spark.py    # Spark đọc raw + đối chiếu manifest
├─ data/raw/ , data/sample/
├─ logs/                     # env_check.txt, verify_raw.txt, *.log
├─ metadata/                 # ingest_log.jsonl, sources.md
├─ docs/                     # architecture, checkpoint report (pptx/docx)
└─ tools/                    # script sinh báo cáo
```

## 3. Setup (≤ 10 phút, Windows)
Yêu cầu: **Python 3.11**, **JDK 17** (Temurin), Git.
```powershell
winget install -e --id EclipseAdoptium.Temurin.17.JDK
winget install -e --id Python.Python.3.11

cd trend-affiliate-bigdata
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env        # sửa JAVA_HOME nếu khác
```
Linux/macOS: `python3.11 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`.

## 4. Chạy
| Bước | Lệnh | Evidence |
|---|---|---|
| Smoke test | `python src/env_check.py` | `logs/env_check.txt` (RESULT: PASS) |
| Ingest tất cả | `python src/ingest_all.py` | `data/raw/...`, `metadata/ingest_log.jsonl` |
| Ingest 1 nguồn | `python src/ingest_tiki_products.py --pages 3` | `_manifest.json` trong run folder |
| Verify bằng Spark | `python src/verify_raw_spark.py` | `logs/verify_raw.txt` (VERIFY RESULT: PASS) |

## 5. Quy ước raw storage
```
data/raw/<dataset>/ingest_date=YYYY-MM-DD/run_<YYYYMMDDTHHMMSSffffffZ>/
    <file raw nguyên bản>     # bytes đúng như source trả về (JSON/XML) hoặc output pytrends (CSV)
    _manifest.json            # source, params, ingest time, bytes, sha256, records, status, errors
    _SUCCESS                  # chỉ có khi run SUCCESS/PARTIAL
```
Dataset: `tiki_products`, `google_trends`, `google_trends_rss`.
Mọi run cũng được append vào `metadata/ingest_log.jsonl` (sổ cái toàn cục).

## 6. Rerun behavior (chạy ingest 3 lần liên tiếp)
- **Append-only theo run_id**: mỗi lần chạy tạo một thư mục `run_<UTC timestamp micro-giây>` mới
  (`mkdir(exist_ok=False)`) → **không bao giờ overwrite** run cũ; raw là bất biến.
- 3 lần chạy ⇒ 3 thư mục run + 3 manifest + 3 dòng trong `ingest_log.jsonl`.
- **Duplicate handling**: sha256 từng file được so với các run SUCCESS trước; nếu trùng, manifest ghi
  `duplicate_of_run` (vẫn giữ file để bảo toàn snapshot). Khử trùng lặp nội dung (theo `product_id` +
  `snapshot_time`) thực hiện ở tầng staging (Buổi 7), không sửa raw.
- Run lỗi giữa chừng: manifest `FAILED`/`PARTIAL`, không có `_SUCCESS` (FAILED) → downstream bỏ qua.

## 7. Nguồn dữ liệu & provenance
Xem [metadata/sources.md](metadata/sources.md).

---

## 8. Hướng dẫn chạy lại Đồ án 4 (Checkpoint 4 – Benchmark & Tối ưu Pipeline)

Mọi thành viên trong nhóm có thể tái lập 100% kết quả benchmark của Đồ án 4 chỉ với 4 bước sau.

### Bước 1: Clone repo & cài đặt môi trường
Yêu cầu: **Python 3.11/3.12**, **JDK 17 hoặc 21**, **Git**.

**Linux / macOS / Cloud Shell:**
```bash
git clone https://github.com/minwell09/final_bigdata.git
cd final_bigdata
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-docs.txt
```

**Windows (PowerShell):**
```powershell
git clone https://github.com/minwell09/final_bigdata.git
cd final_bigdata
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt -r requirements-docs.txt
```

### Bước 2: Đảm bảo có dữ liệu raw (nếu máy mới clone chưa có `data/raw/`)
Vì `data/raw/` không được commit lên Git, nếu thư mục chưa có dữ liệu thì chạy ingest trước:
```bash
python src/ingest_all.py
```

### Bước 3: Sinh bộ dữ liệu benchmark cố định (1,172,000 dòng)
```bash
python src/prepare_benchmark_data.py --scale 2000
```
Kết quả tạo ra trong `data/benchmark/`:
- `products_fact.parquet` (~10.3 MB, 1,172,000 dòng)
- `trends_dim.csv` (~12.9 MB, 32,500 dòng)

### Bước 4: Chạy Benchmark & kiểm tra Correctness
**Chạy lẻ từng chế độ (`baseline`, `e01_bhj`, `e02_part`, `e03_cache`):**
```bash
python src/pipeline_affiliate_spark.py --mode baseline
python src/pipeline_affiliate_spark.py --mode e02_part
```

**Chạy trọn bộ 4 thí nghiệm × 3 runs (12 runs + Spark UI metrics + 7 correctness assertions):**
```bash
python src/run_benchmark_cp4.py
```
Kết quả tự động xuất vào `reports/`:
- `reports/benchmark.csv` — toàn bộ 12 runs + Spark UI metrics (`shuffle`, `tasks`, `maxTask`, `execTime`)
- `reports/benchmark_summary.json` — median, variance, speedup, 7 correctness assertions & SHA-256 checksum
- `reports/explain-before.txt`, `reports/explain-after.txt` — execution plan trước/sau
- `reports/spark_ui_stages_before.json`, `reports/spark_ui_stages_after.json` — bằng chứng Spark UI

### Bước 5 (Tuỳ chọn): Sinh lại biểu đồ & báo cáo Word/PPTX
```bash
python tools/generate_cp4_reports.py
```
Xuất ra `reports/benchmark_before_after.png`, `docs/BigData_DoAn4_Brief_Checkpoint4_Report.docx` và `docs/BigData_DoAn4_Checkpoint4_Report.pptx`.

### Các Git Tags quan trọng
- `checkpoint-2` — Hoàn thành Ingestion & Raw Storage
- `baseline-cp4` — Freeze pipeline gốc Đồ án 4
- `optimized-cp4` / `checkpoint-4` — Bản tối ưu (`E02`: `shuffle.partitions=8`, -28.33% runtime, -92.9% tasks, 7/7 correctness PASS)

---

## 9. Đồ án 5 (Checkpoint 5 – Storage & Serving)

Kiến trúc & data contract: [docs/architecture_cp5_cp6.md](docs/architecture_cp5_cp6.md) · tóm tắt: [checkpoint5.md](checkpoint5.md)

```
Bronze  data/raw/<dataset>/ingest_date=/run_<UTC>/         raw bất biến + _manifest.json (sha256) + _SUCCESS
Silver  data/lake/silver/products/snapshot_date=YYYY-MM-DD/ Parquet, key (snapshot_date, product_id)
        data/lake/silver/products_rejected/                 bản ghi bị cách ly + reject_reason
        data/lake/silver/trend_interest/                    keyword × ngày (không partition)
Gold    data/lake/gold/product_affiliate/                   1 sản phẩm × 1 snapshot: trend_score, affiliate_label, gmv_proxy_vnd
        data/lake/gold/category_label_summary/              snapshot × danh mục × nhãn: item_count, total_sold, gmv_proxy_vnd
Serving src/serve_query.py (Spark SQL) → reports/serving/*.csv|json
```

Nếu máy mới clone chưa có raw: `python src/ingest_all.py` (dữ liệu mới) **hoặc** giải nén raw snapshot
`2026-10-23` của nhóm vào `data/raw/` (manifest đã commit, pipeline tự kiểm sha256).

| Bước | Lệnh | Evidence |
|---|---|---|
| Pipeline Bronze → Silver → Gold → Serving | `python src/run_pipeline.py` | `logs/pipeline_runs.jsonl`, `data/lake/`, `reports/serving/` |
| Truy vấn serving (snapshot/danh mục tuỳ chọn) | `python src/serve_query.py --category 1520` | `reports/serving/top_*_<snapshot>.csv|json` |
| Quality gate + rerun 2 lần + serving vs Gold | `python src/quality_report_cp5.py` | `reports/cp5/quality_report.md|json`, `lake_tree.txt`, `samples/` |
| Benchmark CSV vs Parquet vs Parquet partitioned | `python src/run_storage_benchmark_cp5.py --scale 2000 --runs 5` | `reports/cp5/storage_benchmark.csv|png`, `storage_benchmark_summary.json`, `explain_*.txt` |

Rerun policy: mỗi lần chạy ghi vào `_staging/<run_id>` → quality gate → **thay đúng partition `snapshot_date`**
(không append) → cập nhật `_meta/latest.json`. Cùng snapshot chạy lại ⇒ dữ liệu logic giống hệt (đã kiểm checksum).
Giới hạn: publish bằng rename trên local FS **không phải giao dịch ACID**; benchmark chạy `local[2]` trên dữ liệu
nhân bản từ snapshot thật (không phải benchmark cluster).

## 10. Đồ án 6 (Checkpoint 6 – Integration & Testing)

Tóm tắt, issue log & readiness: [checkpoint6.md](checkpoint6.md)

```bash
python src/run_pipeline.py --help                 # config: --raw-root --lake-root --tiki-run --trends-run --shuffle-partitions
python tests/run_integration_tests.py             # T01–T06 → reports/test-results.csv, reports/tests/
python src/run_e2e_benchmark_cp6.py --runs 3      # e2e baseline (shuffle 200) vs optimized (8) → reports/cp6/
python tools/generate_cp56_reports.py             # sơ đồ + điền docx/pptx CP5, CP6 từ docs/templates/
```

Exit code của `run_pipeline.py`: `0` SUCCESS · `1` lỗi input/config/runtime (không publish) · `3` quality gate FAIL (không publish).
Test chạy trong sandbox `data/test_runs/` với fixture `tests/fixtures/raw` (sinh bằng `tests/build_fixture.py`),
không chạm vào `data/raw` hay `data/lake` thật.

| Test | Nội dung |
|---|---|
| T01 Happy path | Fixture 4 sản phẩm hợp lệ → nhãn, trend_score, GMV đúng expected tính tay; serving đúng |
| T02 Quality | null id / giá âm / rating 7,5 / trùng khóa → quarantine đúng reason, không lọt vào Silver |
| T03 Reconciliation | Snapshot thật: raw (đếm bằng Python) = Silver + rejected = Gold; ΣGMV khớp mọi tầng; serving = Gold |
| T04 Rerun | Chạy lại cùng snapshot → checksum logic = T01, không nhân đôi |
| T05 Fault | Thiếu input / run_id sai / file Bronze bị sửa → exit 1, FAILED, output cũ giữ nguyên |
| T06 Recovery | Khôi phục input, chạy lại → SUCCESS, checksum = T01 |
