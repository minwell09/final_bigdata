# Quality report – Checkpoint 5 (snapshot 2026-10-23)

Tiki run `run_20261023T112429466622Z` · Trends run `run_20261023T112620422164Z`

| Gate | Kiểm tra | Expected | Actual | Kết quả |
|---|---|---|---|---|
| G1 | input = accepted + rejected | 586 | 586 | PASS |
| G2 | silver key unique & required not null | dup=0,null=0 | dup=0,null=0 | PASS |
| G3 | gold product grain = silver grain | rows=586,dup=0 | rows=586,dup=0 | PASS |
| G4 | gold summary KPI reconcile with silver | items=586,gmv=790228562289 | items=586,gmv=790228562289|gp_gmv=790228562289 | PASS |
| G5 | every product has trend interest & label | 0 | 0 | PASS |
| G6 | schema contract | match | match | PASS |

## Rerun cùng snapshot

| Bảng | Run 1 rows / files / checksum | Run 2 rows / files / checksum |
|---|---|---|
| silver/products | 586 / 1 / `60e1353f80b320de` | 586 / 1 / `60e1353f80b320de` |
| silver/products_rejected | 0 / 0 / `73176516d25202c4` | 0 / 0 / `73176516d25202c4` |
| silver/trend_interest | 1860 / 1 / `8315c28d77bc1f75` | 1860 / 1 / `8315c28d77bc1f75` |
| gold/product_affiliate | 586 / 1 / `6f11c8c61a355a39` | 586 / 1 / `6f11c8c61a355a39` |
| gold/category_label_summary | 19 / 1 / `500bf3bc97dae591` | 19 / 1 / `500bf3bc97dae591` |

→ Dữ liệu logic giống hệt: **PASS** (run `pipe_20261217T112437916481Z` vs `pipe_20261217T112457583461Z`)

## Serving vs Gold

Top 5 danh mục (serving) khớp tính lại từ Gold theo khóa: **PASS**
