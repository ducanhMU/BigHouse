# Luồng batch Olist, đủ 9 bảng (mô hình chung)

Nguồn → bronze → silver → gold → Superset cho cả 9 bảng Olist, theo thiết kế chung trong repo: [00 quy ước](../../data_flow/data_design/00-quy-uoc-chung.md), [01 §5 silver chung](../../data_flow/data_design/01-luong-batch.md), [04 chất lượng](../../data_flow/data_design/04-chat-luong-du-lieu.md), [05 gold](../../data_flow/data_design/05-gold-theo-chu-de.md). Bản này mở rộng luồng P0 2 bảng ([demo-p0-olist.md](demo-p0-olist.md)): vẫn mô hình đó, vẫn DAG đó, thêm 7 bảng.

```
src-olist-db ──NiFi──► bronze.olist__* (9) ──Spark, 4 bước──► silver.ecom__* (9 bảng chung) + ecom__rejected ──dbt──► gold.sales__* (4), ops__* (2) ──► Superset
 (olist.*, FULL)
```

| Bước | Thành phần | File |
|---|---|---|
| Nguồn → bronze | NiFi, process group `bronze__db_openmetadata` (từ 20/12, xem [nap-bronze.md](nap-bronze.md)); trước đó là `bronze__olist_batch` | `data_flow/ingestion/nifi_flows/om_db.py` |
| bronze → silver | Spark, `--step 1…4` | `data_flow/lakehouse/spark_jobs/ecom_silver__olist.py` (thay `ecom_silver__olist_orders.py` của P0) |
| silver → gold | dbt trên Trino, model + test | `data_flow/lakehouse/dbt/models/sales/`, `models/ops/` |
| Điều phối silver + gold | Airflow DAG `ecom__p0__olist_batch` (giữ dag_id cũ) | `data_flow/lakehouse/dags/ecom__p0__olist_batch.py` |

## Bảng nào từ đâu

| Bước | Bronze | Silver (bảng chung, Olist là `source_system = olist`, `market = BR`) |
|---|---|---|
| 1 tham chiếu | `olist__geolocation` | `ecom__geolocation`: 1 dòng / zip, toạ độ trung vị trong Brazil (PR-04), tên phổ biến nhất (PR-05) |
| | `olist__product_category_name_translation` | `ecom__category_map`: danh mục gốc → `category_l2` (tên tiếng Anh, PR-07) và `category_l1` (16 nhóm chung, ánh xạ tay) |
| 2 thực thể | `olist__customers` | `ecom__customers`: **1 dòng / người mua thật** (`customer_key = olist:<customer_unique_id>`), giữ danh sách `source_customer_ids`; địa chỉ theo đơn mới nhất; PR-06 |
| | `olist__sellers` | `ecom__sellers` (PR-06) |
| | `olist__products` | `ecom__products`: danh mục chung qua `ecom__category_map`; kích thước thiếu bù trung vị (PR-08); `title`, `brand`, ảnh = NULL (Olist không có) |
| 3 giao dịch | `olist__orders`, `olist__order_items`, `olist__order_payments` | `ecom__orders`, `ecom__order_items`, `ecom__payments`. Đơn có thêm `customer_key`, `payment_method` (PR-10), cột `_usd` |
| 4 text | `olist__order_reviews` | `ecom__reviews` (bảng review chung, [03 §3.1](../../data_flow/data_design/03-luong-text-ban-cau-truc.md)); cảm xúc để NULL cho luồng text điền sau |

Gold ([05](../../data_flow/data_design/05-gold-theo-chu-de.md)):

| Bảng | Grain |
|---|---|
| `gold.sales__orders_wide` | 1 đơn: đơn + vùng của khách + tiền local/USD + thanh toán chính + số tiền khách trả + điểm review (PR-09) |
| `gold.sales__daily` | thị trường × ngày: số đơn, doanh thu, AOV, số khách, % khách mới |
| `gold.sales__category_monthly` | thị trường × danh mục chung (cấp 1, 2) × tháng |
| `gold.sales__product_monthly` | sản phẩm × tháng |
| `gold.ops__delivery_sla` | thị trường × vùng của khách × tháng: ngày giao TB / p90, % trễ |
| `gold.ops__seller_scorecard` | người bán × tháng: doanh thu, % trễ, điểm review TB |

Hai bảng P0 `sales__orders_wide`, `sales__daily` chỉ **thêm cột**, không đổi hay bỏ cột cũ, nên chart Superset đang dùng vẫn chạy.

## Khác với P0

| | P0 | Bản này |
|---|---|---|
| Bảng | orders, order_items | 9 bảng |
| Đọc bronze | toàn bộ các lô, khử trùng | lô mới nhất (`_batch_id` lớn nhất): nguồn nạp FULL, mỗi lô là ảnh đầy đủ |
| Ghi silver | thay cả bảng (`createOrReplace`) | `MERGE` theo khoá (00 §7); bảng P0 đã có thì tự thêm cột mới rồi MERGE |
| `customer_key` | NULL | `olist:<customer_unique_id>` |
| `payment_method` | `unknown` | hình thức chính theo PR-10 |
| Cột USD | không có | có, nhưng NULL + cờ R-ALL-08 cho đến khi có `silver.ecom__fx_rates` (tỷ giá ECB chưa nạp) |
| Rule | R-ORD-01/02/04/05, R-ITM-01…05 | thêm R-ORD-06, R-ALL-03/05/06/08/09, R-GEO, R-CAT, R-CUS, R-SEL, R-PRD, R-PAY, R-REV |

## 1. Nguồn → bronze (NiFi)

Trên server, root:

```bash
cd /opt/lakehouse
python3 -u data_flow/ingestion/nifi_flows/olist_bronze_demo.py --cho 1800
```

Script tạo bảng bronze còn thiếu (cột dạng chuỗi + 5 cột kỹ thuật), dựng process group `bronze__olist_batch` (mỗi bảng một chuỗi `GenerateFlowFile → ExecuteSQLRecord → PutIcebergRecord`), kích hoạt một lần nạp và chờ đến khi lô mới của mọi bảng đủ số dòng nguồn. Process group P0 `bronze__olist_demo` để nguyên.

Kỳ vọng (số dòng một lô): geolocation 1.000.163 · product_category_name_translation 71 · customers 99.441 · sellers 3.095 · products 32.951 · orders 99.441 · order_items 112.650 · order_payments 103.886 · order_reviews 99.224.

## 2. bronze → silver → gold (Airflow)

```bash
docker compose exec -T airflow-apiserver airflow dags unpause ecom__p0__olist_batch </dev/null
docker compose exec -T airflow-apiserver airflow dags trigger ecom__p0__olist_batch </dev/null
```

`silver_step1 → silver_step2 → silver_step3 → silver_step4 → dbt_gold → check_gold`. Log mỗi bước silver in dòng đối soát (`OK`/`LỆCH`: số khoá ở lô bronze = số vào silver + số cách ly) và số dòng dính từng rule; có `LỆCH` thì task lỗi.

## Chạy thử từ clone riêng (ghi vào `dev_<tên>`)

```bash
for st in 1 2 3 4; do sudo lh spark-submit ~/lakehouse/data_flow/lakehouse/spark_jobs/ecom_silver__olist.py --step $st; done
sudo lh dbt build --select sales ops
```

`lh spark-submit` đặt sẵn `LH_DEV_SCHEMA=dev_<tên>` nên silver ghi vào `dev_<tên>`; ở target dev, source `silver` của dbt đọc chính schema đó và gold cũng ghi vào đó.

## Kết quả chạy thử (dev_thu_hien, 11/12/2026)

Bắt đầu từ bản sao của `silver.ecom__orders`, `ecom__order_items`, `ecom__rejected` (P0) để thử đúng đường "bảng cũ thêm cột rồi MERGE".

| Silver | Lô bronze | Vào silver | Cách ly | Cờ (số dòng) |
|---|---|---|---|---|
| `ecom__geolocation` | 1.000.163 điểm | 19.015 zip | 0 | R-ALL-05 8.399 · R-GEO-07 21 |
| `ecom__category_map` | 71 | 71 + 2 bổ sung tay | 0 | — |
| `ecom__customers` | 99.441 `customer_id` | 96.096 người mua | 0 | R-CUS-06 268 |
| `ecom__sellers` | 3.095 | 3.095 | 0 | R-ALL-05 3 · R-SEL-05 7 · R-SEL-06 24 |
| `ecom__products` | 32.951 | 32.947 | 4 (R-PRD-07) | R-PRD-01 2 · R-PRD-02/04/05/06 610 |
| `ecom__orders` | 99.441 | 99.441 | 0 | R-ORD-04 22 · R-ORD-05 1.359 · R-ALL-08 tất cả |
| `ecom__order_items` | 112.650 | 112.650 | 0 | R-ITM-05 8 · R-ALL-08 tất cả |
| `ecom__payments` | 103.886 | 103.886 | 0 | R-PAY-01 3 · R-PAY-02 2 · R-ALL-08 tất cả |
| `ecom__reviews` | 99.224 | 99.224 | 0 | R-REV-02 56.537 (không có chữ) · R-REV-03 5.645 |

Đơn: `customer_key` có đủ 99.441 đơn; `payment_method` credit_card 74.975 · boleto 19.784 · voucher 3.151 · debit_card 1.527 · unknown 4. Chạy lại bước 3: không trùng khoá.

Gold: `dbt build --select sales ops` PASS=39 (6 model, 33 test). `sales__orders_wide` 99.441 · `sales__daily` 614 · `sales__category_monthly` 1.282 · `sales__product_monthly` 61.839 · `ops__delivery_sla` 556 · `ops__seller_scorecard` 16.308. Kiểm tra của DAG: đơn hợp lệ ở silver 98.207 = tổng `n_orders` ở `sales__daily` 98.207. Mọi cột của `gold.sales__daily`, `gold.sales__orders_wide` hiện tại đều còn trong bản mới.

## 3. Superset

User `superset` của Trino chỉ đọc được `silver` và `gold` (`infra/trino/etc/rules.json`), nên bảng ở `dev_<tên>` không lên Superset được. Sau khi merge và chạy DAG trên `/opt/lakehouse`, tạo dataset từ các bảng `gold.sales__*`, `gold.ops__*` mới.

## Chỗ thiết kế chưa định nghĩa, code đang tạm làm

- **R-PAY-02…04**: repo chỉ định nghĩa R-PAY-01. Tạm: R-PAY-02 (P3) số kỳ trả góp = 0 → 1; R-PAY-03 (P1) số tiền NULL hoặc < 0; R-PAY-04 (P3) đơn không có trong `ecom__orders`.
- **R-REV-05** (P3) đơn của review không có trong `ecom__orders`: repo dùng R-REV-01…04 cho việc khác (R-REV-04 chỉ áp cho Amazon).
- **R-GEO-02/07, R-CAT-01/02/05, R-CUS-02/06, R-SEL-05/06, R-PRD-02, 04…07, 09, 10**: lấy mã từ doc thiết kế Olist (Google Docs) vì repo chưa có. Thiếu kích thước/khối lượng dùng **R-PRD-01** của repo (doc Olist gọi là R-PRD-08).
- **Danh mục chung cấp 1** (16 nhóm) là ánh xạ tay trong `CATEGORY_L1` của job Spark; nhóm cần duyệt lại.
- `review_key = olist:<review_id>:<order_id>` vì Olist có `review_id` dùng cho nhiều đơn.
- Chưa làm: `silver.ecom__fx_rates` / `ecom__markets` (tỷ giá ECB), gold `journey__*`, `cx__*` (cần luồng sự kiện / text).
