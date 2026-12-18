# Kiến trúc Checkpoint 5–6: Bronze → Silver → Gold → Serving

![architecture](architecture_cp5_cp6.png)

```mermaid
flowchart LR
  SRC["Tiki listing API<br/>Google Trends / RSS"] -->|src/ingest_*.py| B["BRONZE<br/>data/raw/&lt;dataset&gt;/ingest_date=/run_&lt;UTC&gt;/<br/>raw bytes + _manifest (sha256) + _SUCCESS"]
  B -->|verify manifest| S["SILVER (Parquet snappy)<br/>products · products_rejected · trend_interest<br/>partition snapshot_date"]
  S --> G["GOLD (Parquet)<br/>product_affiliate · category_label_summary"]
  G --> Q["SERVING<br/>Spark SQL views → reports/serving/*.csv|json"]
  subgraph RUN["src/run_pipeline.py (1 lệnh)"]
    direction LR
    st["_staging/&lt;run_id&gt;"] --> qg["quality gate G1–G6"] --> pub["publish partition<br/>+ _meta/latest.json"] --> log["logs/pipeline_runs.jsonl"]
  end
```

## Data contract

| Tầng / bảng | Grain & khóa | Cột chính | Partition | Cập nhật |
|---|---|---|---|---|
| Bronze `tiki_products`, `google_trends` | file raw của 1 run ingest | bytes nguyên bản | `ingest_date=` / `run_<UTC>` | append-only, không sửa |
| Silver `products` | 1 sản phẩm × 1 `snapshot_date`; key `(snapshot_date, product_id)` | product_id bigint, category_id int, category_name, product_name, brand_name, price_vnd bigint, original_price_vnd, discount_rate int, rating_average double, review_count, quantity_sold bigint, source_run_id, source_file, source_position | `snapshot_date` | overwrite partition |
| Silver `products_rejected` | 1 bản ghi input lỗi | dữ liệu gốc + `reject_reason` | `snapshot_date` | overwrite partition |
| Silver `trend_interest` | 1 keyword × 1 ngày; key `(trend_group, keyword, trend_date)` | interest int, is_partial | không (≈1,9k dòng) | overwrite bảng |
| Gold `product_affiliate` | 1 sản phẩm × 1 snapshot | sold/rating/discount score, trend_boost, trend_score, affiliate_label, gmv_proxy_vnd | `snapshot_date` | overwrite partition |
| Gold `category_label_summary` | snapshot × danh mục × nhãn | item_count, total_sold, gmv_proxy_vnd (VND), avg_trend_score | `snapshot_date` | overwrite partition |

**Quy tắc làm sạch (Silver):** `product_id` null → `null_product_id`; tên rỗng; danh mục ngoài config; giá null/≤0 →
`invalid_price`; rating ∉ [0,5]; discount ∉ [0,100]; sold < 0; trùng `(snapshot_date, product_id)` → giữ bản ghi
đầu theo (category, page, position), các bản sau → `duplicate_key`. Null policy: brand rỗng → `UNKNOWN`; rating /
discount / review / sold thiếu → 0 (Tiki bỏ trường khi chưa có).

**KPI (Gold):** `trend_score = min(40, 5·ln(1+sold)) + 4·rating + min(15, 0,3·discount) + 0,25·avg_trend_interest`
(avg_trend_interest = trung bình interest các ngày không partial của nhóm keyword gắn với danh mục).
Nhãn: ≥65 HOT, ≥45 RISING, ≥25 STABLE, còn lại COLD. `gmv_proxy_vnd = price_vnd × quantity_sold` (VND, sold lũy kế Tiki).
Freshness: theo snapshot ingest (ghi `freshness_hours` trong log).

**Quality gate trước publish:** G1 input = accepted + rejected · G2 khóa Silver duy nhất, cột bắt buộc không null ·
G3 Gold product cùng grain Silver · G4 Σitem_count, ΣGMV Gold = Silver · G5 mọi SP có trend & nhãn · G6 schema contract.

## Quyết định lưu trữ
- **Parquet** cho Silver/Gold: đọc theo cột, giữ kiểu, nén snappy (−91% dung lượng so với CSV, nhanh ~6–7× trong benchmark CP5).
- **Partition `snapshot_date`**: workload lọc theo ngày, cardinality thấp; không partition theo `product_id` (hàng trăm nghìn thư mục nhỏ) hay `category_id` (5 giá trị, lệch).
- **Không dùng MongoDB/SQL DB** ở giai đoạn này: chỉ có truy vấn phân tích batch; Spark SQL đủ. Nếu cần API lookup theo sản phẩm → đẩy Gold `product_affiliate` sang MongoDB với unique index `(snapshot_date, product_id)` + upsert.
- **Batch thay vì streaming (CP6)**: nguồn Tiki/Trends cập nhật theo ngày, KPI theo snapshot; Kafka chưa có giá trị tương xứng.
- **Khi dữ liệu ×100**: partition theo tháng + compaction, chuyển sang Delta Lake/Iceberg (ACID, MERGE), chạy trên cluster/S3.
