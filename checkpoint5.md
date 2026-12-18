# Checkpoint 5 – Storage & Serving

**Đề tài:** AI truy xuất xu hướng để gắn nhãn Affiliate cho sàn TMĐT · **Nhóm:** Trần Tấn Toàn (NT), Phạm Xuân Khoa, Hồ Tuấn Anh, Trần Thanh Lam
**Snapshot:** Tiki `run_20261023T112429466622Z` + Google Trends `run_20261023T112620422164Z` (snapshot_date `2026-10-23`)
**Báo cáo:** `docs/BigData_DoAn5_Checkpoint5_Report.pptx` (6 slide) · `docs/BigData_DoAn5_Brief_Checkpoint5_Report.docx`

## 1. Kiến trúc
Bronze (raw bất biến + manifest sha256) → Silver Parquet (partition `snapshot_date`) → Gold Parquet (KPI affiliate) →
Serving Spark SQL. Chi tiết, data contract & lý do lựa chọn: [docs/architecture_cp5_cp6.md](docs/architecture_cp5_cp6.md).

## 2. Silver / Gold (snapshot thật)
| Bảng | Grain | Dòng | File |
|---|---|---|---|
| silver/products | SP × snapshot | 586 | 1 (48,8 KB) |
| silver/products_rejected | bản ghi lỗi | 0 | 0 |
| silver/trend_interest | keyword × ngày | 1.860 | 1 |
| gold/product_affiliate | SP × snapshot | 586 | 1 |
| gold/category_label_summary | snapshot × danh mục × nhãn | 19 | 1 |

Tổng GMV proxy = **790.228.562.289 VND**, khớp giữa Silver, Gold product và Gold summary. Fixture test cho thấy quy tắc
làm sạch hoạt động (8 input = 4 accepted + 4 rejected). Sample: `reports/cp5/samples/`, tree: `reports/cp5/lake_tree.txt`.

## 3. Serving (`src/serve_query.py`)
Người dùng: team affiliate marketing. Q1 – Top 5 danh mục theo GMV proxy của sản phẩm HOT + RISING (snapshot 2026-10-23):

| # | Danh mục | SP HOT+RISING | GMV proxy (tỷ VND) |
|---|---|---|---|
| 1 | Điện thoại - Máy tính bảng | 25 | 335,7 |
| 2 | Làm đẹp - Sức khỏe | 116 | 274,0 |
| 3 | Điện gia dụng | 107 | 131,8 |
| 4 | Thiết bị số - Phụ kiện số | 101 | 45,6 |
| 5 | Thời trang nữ | 19 | 2,1 |

Q2 – Top 10 sản phẩm HOT/RISING của danh mục đứng đầu → `reports/serving/top_products_2026-10-23.csv`.
Kết quả serving khớp tính lại từ Gold bằng pandas (theo `category_id`): **PASS**.

## 4. Benchmark (`reports/cp5/`)
1.172.000 dòng Silver (586 SP thật × 2000, trải 30 ngày, biến thiên tất định) · local[2], driver 2g, shuffle 8,
AQE off · Parquet snappy, CSV không nén đọc bằng schema tường minh · 1 warm-up/layout, 5 lần đo xoay vòng, không cache.

| Layout | Bytes / files | Median q 1 ngày (s) | Median q toàn bộ (s) |
|---|---|---|---|
| CSV | 270.753.330 B (258,2 MB) / 8 | 2,097 | 1,835 |
| Parquet | 23.934.078 B (22,8 MB) / 8 | 0,307 | 0,244 |
| Parquet partition `snapshot_date` | 14.417.979 B (13,7 MB) / 30 | 0,302 | 0,305 |

Storage saving: Parquet **91,16%**, partitioned **94,67%**. Speedup median CSV/Parquet: **6,82×** (1 ngày), **7,52×** (toàn bộ).
Kết quả của 3 layout giống hệt nhau. Plan: Parquet chỉ đọc 3–4 cột (ReadSchema). Layout partitioned có
`PartitionFilters: snapshot_date = 2026-10-23`, nên chỉ đọc 1/30 file. Ở quy mô này runtime khoảng 0,3 s, phần lớn là
chi phí lập lịch job, nên partition chưa nhanh hơn rõ rệt; với query toàn lịch sử còn chậm hơn nhẹ vì phải mở 30 file
nhỏ (~470 KB/file).
Giới hạn: local mode, page cache đã ấm sau warm-up, dữ liệu nhân bản (tên sản phẩm lặp nhiều nên nén tốt hơn thực tế).

## 5. Correctness & rerun
`python src/quality_report_cp5.py` → `reports/cp5/quality_report.md`: G1–G6 PASS. Hai lần chạy cùng snapshot
cho row count, số file và checksum logic từng bảng giống hệt (vì publish overwrite theo partition, không append).

## 6. Quyết định & bước tiếp
Giữ Parquet + partition `snapshot_date`. Rủi ro: overwrite trên local FS không ACID (đã giảm bằng staging + gate +
`latest.json`), small files khi nhiều snapshot nhỏ. Bước tiếp: ingest thêm snapshot thật, cache Bronze ở bước Silver,
tích hợp + test end-to-end (Checkpoint 6).
