# 01 — Luồng batch: Olist → bronze → silver

> Dựa trên bản PDF "Data Design (chuẩn hoá theo tầng)" của nhóm data flow, đã rà soát và chỉnh cho khớp [quy ước chung](00-quy-uoc-chung.md). Các điểm đã chỉnh liệt kê ở [§6](#6-rà-soát-bản-pdf).

## 1. Nguồn

`src-olist-db` (PostgreSQL), schema `olist`: mỗi file CSV của Olist là một bảng, giữ nguyên tên cột (kể cả lỗi chính tả). Chuỗi rỗng đã đổi thành NULL, còn lại giữ nguyên. Tổng khoảng 126 MB.

Các bảng giao dịch có thêm cột `updated_at` (giờ UTC lúc dòng được ghi ở nguồn) để nạp INCREMENTAL. Ở chế độ *live* ([02 §2](02-luong-streaming-hanh-vi.md#2-generator--ứng-dụng-sàn-giả-lập)), generator thêm đơn mới và cập nhật trạng thái đơn bằng cách đổi `updated_at`.

| Bảng nguồn | Số dòng (bộ gốc) | Khoá | Chế độ nạp | Cột mốc |
|---|---|---|---|---|
| `olist.orders` | 99.441 | `order_id` | INCREMENTAL | `updated_at` |
| `olist.order_items` | 112.650 | `order_id`, `order_item_id` | INCREMENTAL | `updated_at` |
| `olist.order_payments` | 103.886 | `order_id`, `payment_sequential` | INCREMENTAL | `updated_at` |
| `olist.order_reviews` | 99.224 | `review_id`, `order_id` | INCREMENTAL | `updated_at` |
| `olist.customers` | 99.441 | `customer_id` | FULL | — |
| `olist.sellers` | 3.095 | `seller_id` | FULL | — |
| `olist.products` | 32.951 | `product_id` | FULL | — |
| `olist.product_category_name_translation` | 71 | `product_category_name` | FULL | — |
| `olist.geolocation` | 1.000.163 | không có (nhiều điểm / zip) | FULL | — |

⚠️ Cần kiểm trên DB thật: bảng nào đã có `updated_at`. Bản PDF nói "4 bảng giao dịch" nhưng chỉ mô tả cột này ở `orders`, `order_items`, `order_payments`. Nếu `order_reviews` chưa có thì thêm, hoặc chuyển bảng này sang FULL.

Lệnh kiểm nhanh (root trên server):

```bash
docker exec -it lakehouse-postgres-1 psql -U postgres -d src-olist-db -c \
 "SELECT table_name FROM information_schema.columns WHERE table_schema='olist' AND column_name='updated_at' ORDER BY 1"
```

## 2. Bronze (duc_anh, NiFi)

Điều khiển bằng metadata trên OpenMetadata ([QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md)): mỗi bảng nguồn gắn tag `Ingest.Daily` (hoặc `Ingest.Hourly`) và custom property `ingest_mode`, `increment_column`.

| Bảng bronze | Từ nguồn | Cách ghi | 1 dòng = |
|---|---|---|---|
| `bronze.olist__orders` | `olist.orders` | append | 1 phiên bản của đơn ở một lần nạp |
| `bronze.olist__order_items` | `olist.order_items` | append | 1 phiên bản của dòng hàng |
| `bronze.olist__order_payments` | `olist.order_payments` | append | 1 phiên bản của lần thanh toán |
| `bronze.olist__order_reviews` | `olist.order_reviews` | append | 1 phiên bản của review |
| `bronze.olist__customers` | `olist.customers` | ghi đè | 1 khách theo đơn |
| `bronze.olist__sellers` | `olist.sellers` | ghi đè | 1 người bán |
| `bronze.olist__products` | `olist.products` | ghi đè | 1 sản phẩm |
| `bronze.olist__product_category_name_translation` | như tên | ghi đè | 1 danh mục |
| `bronze.olist__geolocation` | `olist.geolocation` | ghi đè | 1 điểm toạ độ (nhiều điểm / zip) |

Cột: giữ nguyên cột và kiểu nguồn, cộng cột kỹ thuật ([00 §2](00-quy-uoc-chung.md#2-cột-kỹ-thuật)). Ánh xạ kiểu PostgreSQL → Iceberg: `varchar`/`char`/`text` → `string`, `integer` → `int`, `numeric(p,s)` → `decimal(p,s)`, `double precision` → `double`, `timestamp` → `timestamp` (không múi giờ). Schema cột chi tiết từng bảng xem bản PDF mục 2.2 (giữ nguyên).

## 3. Silver (thu_hien, luu_ly, Spark)

### 3.1 Danh sách bảng

| Bảng silver | Từ bronze | 1 dòng = | Khoá chính | Cách ghi |
|---|---|---|---|---|
| `silver.ecom__geolocation` | geolocation | 1 mã zip | `zip_code_prefix` | overwrite |
| `silver.ecom__customers` | customers + silver geolocation | 1 khách theo đơn | `customer_id` | overwrite |
| `silver.ecom__sellers` | sellers + silver geolocation | 1 người bán | `seller_id` | overwrite |
| `silver.ecom__products` | products + category translation (+ catalog P3) | 1 sản phẩm | `product_id` | overwrite |
| `silver.ecom__orders` | orders | 1 đơn | `order_id` | MERGE |
| `silver.ecom__order_items` | order_items | 1 dòng hàng | `order_id`, `order_item_id` | MERGE |
| `silver.ecom__order_payments` | order_payments | 1 lần thanh toán | `order_id`, `payment_sequential` | MERGE |
| `silver.ecom__order_reviews` | order_reviews (+ phân tích text, [03](03-luong-tai-lieu.md)) | 1 review của 1 đơn | `review_id`, `order_id` | MERGE |

### 3.2 Thứ tự chạy

Rule tham chiếu (R-ORD-06, R-ITM-05) cần bảng danh mục đã có, nên không chạy song song tất cả:

```
geolocation ─► customers, sellers ─┐
products ──────────────────────────┼─► orders ─► order_items, order_payments, order_reviews
```

### 3.3 `silver.ecom__orders`

Rule: R-ALL-01…07, R-ORD-01…06, PR-01, PR-03 ([04](04-chat-luong-du-lieu.md)).

| Cột | Kiểu | Null? | Lấy từ / xử lý |
|---|---|---|---|
| `order_id` | string | không | khử trùng theo PR-01, PR-03 |
| `customer_id` | string | không | |
| `status` | string | không | `lower(trim(order_status))`; 8 giá trị: `created`, `approved`, `invoiced`, `processing`, `shipped`, `delivered`, `canceled`, `unavailable` |
| `purchase_ts` | timestamp | không | `order_purchase_timestamp` |
| `approved_ts` | timestamp | có | `order_approved_at` (không bao giờ fill) |
| `delivered_carrier_ts` | timestamp | có | `order_delivered_carrier_date` |
| `delivered_customer_ts` | timestamp | có | `order_delivered_customer_date` |
| `estimated_delivery_date` | date | không | `CAST(order_estimated_delivery_date AS date)` |
| `purchase_date` | date | không | `CAST(purchase_ts AS date)` |
| `delivery_days` | double | có | `(delivered_customer_ts − purchase_ts)` tính theo ngày; NULL nếu chưa giao hoặc dính R-ORD-05 |
| `delay_days` | int | có | `datediff(CAST(delivered_customer_ts AS date), estimated_delivery_date)`; âm là sớm |
| `is_late` | boolean | có | `delay_days > 0`; NULL nếu chưa giao |
| `is_valid_sale` | boolean | không | `status NOT IN ('canceled','unavailable')` và không dính R-ORD-02 |
| `has_timestamp_issue` | boolean | không | dính R-ORD-04 hoặc R-ORD-05 |
| `is_synthetic` | boolean | không | `order_id` bắt đầu bằng `syn` |
| `updated_at` | timestamp | không | mốc nguồn |
| `dq_flags`, `_ingest_ts`, `_source`, `_batch_id`, `_silver_ts` | | | [00 §2](00-quy-uoc-chung.md#2-cột-kỹ-thuật) |

### 3.4 `silver.ecom__order_items`

Rule: R-ALL-01…07, R-ITM-01…05, PR-01.

| Cột | Kiểu | Null? | Lấy từ / xử lý |
|---|---|---|---|
| `order_id` | string | không | |
| `order_item_id` | int | không | |
| `product_id` | string | không | |
| `seller_id` | string | không | |
| `shipping_limit_ts` | timestamp | không | `shipping_limit_date` |
| `price` | decimal(12,2) | không | |
| `freight_value` | decimal(12,2) | không | NULL → 0 (R-ITM-03) |
| `item_total` | decimal(12,2) | không | `price + freight_value` |
| `updated_at` | timestamp | không | |
| `dq_flags` + cột kỹ thuật | | | |

### 3.5 Các bảng còn lại (tóm tắt, chi tiết bổ sung khi tới P1)

| Bảng | Cột chính (sau đổi tên) | Xử lý đáng chú ý |
|---|---|---|
| `ecom__geolocation` | `zip_code_prefix`, `lat`, `lng`, `city`, `state`, `n_points` | PR-04 (trung vị toạ độ trong lãnh thổ Brazil), PR-05 (tên phổ biến nhất) |
| `ecom__customers` | `customer_id`, `customer_unique_id`, `zip_code_prefix`, `city`, `state`, `lat`, `lng` | R-ALL-05, PR-06 |
| `ecom__sellers` | `seller_id`, `zip_code_prefix`, `city`, `state`, `lat`, `lng` | R-ALL-05, PR-06; `zip_code_prefix` về chuỗi 5 ký tự |
| `ecom__products` | `product_id`, `category`, `category_en`, `name_length`, `description_length`, `photos_qty`, `weight_g`, `length_cm`, `height_cm`, `width_cm`, `product_name` (P3) | PR-07 (tên tiếng Anh), PR-08 (fill kích thước, ghi cờ P2) |
| `ecom__order_payments` | `order_id`, `payment_sequential`, `payment_type`, `installments`, `payment_value` | `payment_type` thuộc 5 giá trị; `not_defined` gắn cờ P3 |
| `ecom__order_reviews` | `review_id`, `order_id`, `score`, `comment_title`, `comment_message`, `created_ts`, `answered_ts`, `comment_lang`, `sentiment` | PR-02 (trùng hoàn toàn); `review_id` trùng giữa nhiều đơn là bình thường ở Olist; `sentiment` từ luồng 3 |

## 4. Đối soát

| Kiểm | Ngưỡng |
|---|---|
| Số dòng nguồn (FULL) = số dòng lô bronze mới nhất | lệch 0 |
| Số `order_id` khác nhau ở bronze = silver `ecom__orders` + số dòng `ecom__rejected` của bảng đó | lệch 0 ("không dòng nào biến mất") |
| `MAX(updated_at)` nguồn − `MAX(updated_at)` silver | ≤ 2 chu kỳ nạp |

## 5. Khối lượng và tài nguyên

Bộ gốc nhỏ (≈ 126 MB, bảng lớn nhất là geolocation 1 triệu dòng): một job Spark 2 core / 2 GB chạy cả luồng trong vài phút. Không cần partition ở bảng danh mục.

## 6. Rà soát bản PDF

Các điểm đã chỉnh so với bản PDF, cần nhóm xác nhận:

| # | Bản PDF | Chỉnh thành | Lý do |
|---|---|---|---|
| 1 | Bảng giao dịch "Đọc FULL, ghi nối thêm" | INCREMENTAL theo `updated_at`, append | Đọc FULL rồi nối thêm làm bronze phình gấp N lần sau N lần nạp; có `updated_at` thì đọc phần mới thôi |
| 2 | `customers` ghi đè, các bảng danh mục khác để trống | Mọi bảng FULL đều ghi đè trong một giao dịch | Hợp đồng bronze QĐ-003 |
| 3 | `price` `numeric(12,2)` ở nguồn, `decimal(10,2)` ở bronze/silver | `decimal(12,2)` xuyên suốt | Bronze giữ kiểu nguồn; silver theo quy ước tiền |
| 4 | `seller_zip_code_prefix` kiểu `int` | Bronze giữ kiểu nguồn; silver luôn chuỗi 5 ký tự | Số 0 đầu bị mất nếu để số |
| 5 | "Các bảng còn lại chạy song song" | Thứ tự ở §3.2 | R-ORD-06, R-ITM-05 cần bảng danh mục |
| 6 | Cột kỹ thuật 3 cột | Thêm `_op`, `_op_ts` (và `_kafka_*`, `_file_*` theo nguồn) | Hợp đồng QĐ-003, dùng chung cho ba luồng |
| 7 | `shipping _limit_date`, `dg_flags`, `update_id`, `silver.ecom_rejected` | `shipping_limit_date`, `dq_flags`, `updated_at`, `silver.ecom__rejected` | Lỗi gõ |
| 8 | Silver "đọc lô bronze mới nhất" cho mọi bảng | Bảng FULL: lô mới nhất. Bảng INCREMENTAL: mọi lô chưa xử lý | Đọc mỗi lô mới nhất sẽ bỏ sót cập nhật ở các lô giữa |
