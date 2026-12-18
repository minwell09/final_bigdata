# Checkpoint 6 – Tích hợp hệ thống, kiểm thử & nghiệm thu thử

**Báo cáo:** `docs/BigData_DoAn6_Checkpoint6_Report.pptx` (6 slide) · `docs/BigData_DoAn6_Brief_Checkpoint6_Report.docx`
**Trạng thái nghiệm thu thử: READY.** E2E chạy bằng 1 lệnh, T01–T06 đạt 6/6 PASS, README và evidence đủ. Không có P0/P1; còn 3 issue P2.

## 1. Kiến trúc thực tế (batch)
Nguồn (Tiki API, Google Trends) → `src/ingest_*.py` → Bronze `data/raw` (manifest) → `src/run_pipeline.py`
(verify sha256 → Silver → Gold → quality gate → publish → serving) → `reports/serving/`. Chọn batch vì nguồn cập nhật theo ngày
và KPI tính theo snapshot. Không dùng Kafka. Sơ đồ: [docs/architecture_cp5_cp6.md](docs/architecture_cp5_cp6.md).

## 2. End-to-end
```bash
python src/run_pipeline.py            # exit 0 SUCCESS | 1 lỗi input/config | 3 quality gate FAIL (không publish)
```
Snapshot 2026-10-23: 586 bản ghi → Silver 586 → Gold 586 SP / 19 dòng summary; GMV proxy 790,2 tỷ VND.
Log mỗi run (`logs/pipeline_runs.jsonl`): run_id, timestamp, git commit, config, snapshot, rows, runtime từng stage,
status, error, freshness_hours. Log không chứa secret.

## 3. Kiểm thử (`python tests/run_integration_tests.py` → `reports/test-results.csv`)
| ID | Test | Status |
|---|---|---|
| T01 | Happy path: fixture 4 SP → nhãn/score/GMV = expected tính tay (ΣGMV 123.000.000 VND) | PASS |
| T02 | Quality: null id, giá âm, rating 7,5, trùng khóa → quarantine đúng reason | PASS |
| T03 | Reconciliation snapshot thật: raw 586 = Silver 586 = Gold 586; ΣGMV khớp 4 tầng; serving = Gold | PASS |
| T04 | Rerun cùng snapshot: vẫn 4 dòng, checksum logic = T01 | PASS |
| T05 | Fault: thiếu input / run_id sai / Bronze bị sửa → exit 1, FAILED, output cũ giữ nguyên | PASS |
| T06 | Recovery: khôi phục input → SUCCESS, checksum = T01 | PASS |

## 4. Benchmark e2e (`python src/run_e2e_benchmark_cp6.py --runs 3` → `reports/cp6/`)
Đo toàn bộ pipeline, mỗi lần chạy một JVM mới, 1 warm-up/cấu hình, thứ tự xoay vòng, snapshot thật.

| Cấu hình | Run 1 / 2 / 3 (s) | Median (s) |
|---|---|---|
| Baseline `shuffle.partitions=200` | 26,13 / 26,08 / 27,03 | 26,13 |
| Optimized `shuffle.partitions=8` (E02 từ CP4) | 19,39 / 18,40 / 19,39 | 19,39 |

Speedup **1,35×** (−25,8%). Checksum logic giống hệt giữa 2 cấu hình nên **KEEP**. Stage chậm nhất là Silver (~10 s), xem issue P2.

## 5. Issue log
| Mức / lỗi | Người / hạn | Kiểm chứng sau sửa |
|---|---|---|
| P2 – Chỉ có 1 snapshot thật; benchmark lưu trữ dùng dữ liệu nhân bản | Tấn Toàn + Xuân Khoa / trước Buổi 15 | Ingest ≥3 snapshot; T03 + T04 PASS từng snapshot |
| P2 – Bước Silver đọc JSON Bronze 3 lần (count + 2 lần ghi) | Tuấn Anh / trước Buổi 15 | `bronze.cache()`; chạy lại e2e benchmark; T01–T06 PASS |
| P2 – Publish bằng rename trên local FS, không ACID | Thanh Lam / Buổi 15 | README nêu giới hạn; T05; hướng Delta Lake |

## 6. Kế hoạch demo Buổi 15
Live: `run_pipeline.py` → `serve_query.py --category 1520` → `tests/run_integration_tests.py`. Phương án dự phòng:
log và CSV đã ghi sẵn trong `reports/`, khi trình bày phải nói rõ đó là kết quả ghi sẵn, không phải chạy live. Trước buổi: tag `checkpoint-6`,
chạy lại test và benchmark trên commit cuối.
