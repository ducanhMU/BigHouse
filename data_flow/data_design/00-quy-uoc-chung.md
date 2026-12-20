# 00 — Quy ước chung

Mọi bảng, topic, file thuộc lakehouse theo trang này. Ngoại lệ ghi trong file của luồng.

## 1. Đặt tên

| Đối tượng | Mẫu | Ví dụ |
|---|---|---|
| Topic Kafka | `<hệ thống>.<schema>.<thực thể>` | `web.ga4.events`, `shop.oms.order_status` |
| File trong `landing` | `landing/<nguồn>/<loại>/dt=YYYY-MM-DD/<tên>` | `landing/uci_retail/invoices/dt=2010-11-01/part-0.csv` |
| Bảng bronze | `bronze.<nguồn>__<bảng nguồn>` (QĐ-003) | `bronze.olist__orders`, `bronze.uci_retail__invoices`, `bronze.web__ga4_events` |
| Bảng silver | `silver.ecom__<thực thể>` — mô hình chung, **không theo nguồn** | `silver.ecom__orders` (đơn của cả 4 thị trường) |
| Bảng gold | `gold.<chủ đề>__<bảng>` | `gold.sales__daily`, `gold.funnel__product`, `gold.cx__review_sentiment` |
| Cột | `snake_case`; thời điểm `_ts`, ngày `_date`, cờ `is_`/`has_`, số đếm `n_`, tiền có hậu tố đơn vị `_local` / `_usd` | `purchase_ts`, `purchase_date_local`, `order_value_usd` |

Gold dùng **một schema `gold`** và tiền tố chủ đề (không tách schema theo chủ đề), để quyền `serving_user` (SELECT trên `gold`) và OpenMetadata đơn giản. Bronze giữ **nguyên tên cột nguồn**; silver mới đổi tên.

## 2. Thị trường và hệ thống nguồn

| `market` | `source_system` | Tiền | Múi giờ | Ngôn ngữ text |
|---|---|---|---|---|
| `BR` | `olist` | BRL | `America/Sao_Paulo` | pt |
| `UK` | `uci_retail` | GBP | `Europe/London` | en |
| `VN` | `shop` | VND | `Asia/Ho_Chi_Minh` | en (review, ticket); vi (từ khoá tìm kiếm) |
| `US` | `shop` | USD | `America/New_York` | en |

Danh sách này là bảng tham chiếu `silver.ecom__markets` (nạp từ `data_flow/lakehouse/dbt/seeds/ecom__markets.csv`). Bảng tham chiếu khác nạp từ seed có tiền tố `silver.ref__*`: tỷ giá VND, tỉnh/thành VN, danh mục Amazon.

## 3. Khoá

Ba nguồn có thể trùng mã (ví dụ hai hệ thống cùng có khách "12345"), nên **khoá silver/gold luôn có tiền tố nguồn**:

| Khoá | Dạng | Ví dụ |
|---|---|---|
| `order_key` | `<source_system>:<mã đơn nguồn>` | `olist:e481f51cbdc54678b7cc49136f2d6af7`, `uci_retail:536365`, `shop:VN-2026-000123` |
| `customer_key` | `<source_system>:<mã khách nguồn>` | Olist dùng `customer_unique_id` (người mua thật), **không** dùng `customer_id` |
| `product_key` | `<source_system>:<mã sản phẩm nguồn>` | `olist:4244…`, `uci_retail:85123A`, `amazon:B07XYZ1234` (sản phẩm `shop` dùng mã ASIN của Amazon) |
| `seller_key`, `review_key`, `ticket_key`, `session_id`, `event_id` | tương tự | |

Silver giữ thêm mã gốc (`source_order_id`, …) để truy ngược. Dữ liệu sinh có `is_synthetic = true`.

## 4. Thời gian

| Loại | Lưu ở silver | Lý do |
|---|---|---|
| Thời điểm nghiệp vụ (`purchase_ts`, `event_ts`…) | `timestamptz`, **UTC** | So sánh được giữa thị trường |
| Ngày nghiệp vụ (`purchase_date_local`, `event_date_local`) | `date` theo **múi giờ của thị trường** | Báo cáo "theo ngày" đúng ngày của khách nước đó |
| Thời gian kỹ thuật (`_ingest_ts`, `_silver_ts`) | `timestamptz` UTC | Đo độ trễ, đối soát |

Nguồn không kèm múi giờ (Olist, UCI) được hiểu là giờ địa phương của thị trường rồi đổi sang UTC ở silver. Sự kiện Kafka gửi ISO-8601 có offset.

Các thị trường có **khoảng thời gian khác nhau** (BR 2016–2018, UK 2009–2011, VN/US hiện tại). Không dịch năm cho khớp nhau; dashboard so sánh thị trường theo chỉ số tương đối (tăng trưởng, tỷ lệ) hoặc lọc từng thị trường.

## 5. Tiền tệ

- Silver giữ **tiền địa phương** (`*_local`, `decimal(14,2)`; VND không có số lẻ nhưng vẫn để chung kiểu) và **USD** (`*_usd`, `decimal(14,2)`).
- Quy đổi bằng **tỷ giá ngày giao dịch** từ `silver.ecom__fx_rates` (ECB, cuối tuần/ngày lễ lấy ngày làm việc gần nhất trước đó). Lưu luôn `fx_rate_to_usd` đã dùng trên dòng.
- Gold báo cáo toàn cầu bằng USD; báo cáo từng thị trường dùng cả hai.

## 6. Danh mục sản phẩm chung

Mỗi nguồn một cách phân loại (Olist: 71 danh mục tiếng Bồ Đào Nha; UCI: không có danh mục, chỉ có mô tả; Amazon: cây danh mục nhiều cấp). Silver ánh xạ tất cả về **danh mục chung 2 cấp** (`category_l1`, `category_l2`, khoảng 15–25 nhóm cấp 1), qua bảng `silver.ecom__category_map`:

| Cột | Ý nghĩa |
|---|---|
| `source_system`, `source_category` | Danh mục gốc |
| `category_l1`, `category_l2` | Danh mục chung |
| `mapping_method` | `manual` (file seed), `keyword` (luật từ khoá trên tên/mô tả), `model` (phân loại text) |
| `mapping_confidence` | 0–1; `manual` = 1 |

UCI không có danh mục: gán bằng luật từ khoá trên `Description` (ví dụ `LIGHT`, `LANTERN` → Home › Lighting), phần không khớp là `unknown`.

## 7. Cột kỹ thuật và cách ghi

**Bronze** (hợp đồng QĐ-003): `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`; thêm `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_ts`, `_raw` (Kafka) hoặc `_file_path`, `_file_size`, `_file_modified_ts` (file).

**Silver**: giữ `_ingest_ts`, `_source`, `_batch_id` của dòng bronze được chọn; thêm `market`, `source_system`, `dq_flags` (`array<string>`, [04](04-chat-luong-du-lieu.md)), `_silver_ts`.

| Tầng | Loại bảng | Cách ghi | Partition |
|---|---|---|---|
| Bronze | FULL (danh mục) | Ghi đè trong một giao dịch | `day(_ingest_ts)` |
| Bronze | INCREMENTAL, Kafka, file | Append | `day(_ingest_ts)` |
| Silver | Thực thể (customers, products…) | `MERGE` theo khoá | `market` |
| Silver | Giao dịch, sự kiện | `MERGE` theo khoá | `market`, `month(purchase_date_local)` / `day(event_date_local)` |
| Gold | Tổng hợp | dbt `incremental` (merge) hoặc `table` | theo ngày/tháng nghiệp vụ |

Job silver nhớ `_batch_id` lớn nhất đã xử lý cho mỗi bảng bronze, chỉ đọc lô mới; chạy lại cho cùng kết quả.

## 8. Spark làm gì ở silver

| Kỹ thuật | Ở đâu | Ghi chú |
|---|---|---|
| **Hợp nhất schema khác nhau** về mô hình chung | orders, order_items, customers, products từ Olist + UCI + shop | Mỗi nguồn một hàm ánh xạ → `unionByName` |
| **Join theo mốc thời gian (as-of)** với tỷ giá | mọi bảng có tiền | Tỷ giá ngày gần nhất ≤ ngày giao dịch |
| Đổi múi giờ theo thị trường | mọi cột thời gian | |
| **Tách hoá đơn UCI**: huỷ (`C…`), mã phí (`POST`, `M`, `BANK CHARGES`…), khớp hoá đơn huỷ với hoá đơn gốc | `ecom__orders`, `ecom__returns` | Bài toán làm sạch dữ liệu thật |
| **Explode/pivot dữ liệu lồng nhau** | GA4 `event_params`, `items`; Amazon `details`, `features`, `categories` | `explode`, `map_from_entries`, `from_json` |
| **Sessionize** bằng window function, xử lý sự kiện đến trễ | `ecom__sessions` | khoảng nghỉ 30 phút, tính lại 3 ngày gần nhất |
| Khử trùng, chọn bản ghi theo priority rule | mọi bảng | `row_number()` theo PR-xx |
| Làm sạch text, phát hiện ngôn ngữ | reviews, tickets, từ khoá tìm kiếm | |
| **Spark ML**: chấm cảm xúc, phân loại intent, phân loại danh mục | `ecom__reviews`, `ecom__support_tickets`, `ecom__category_map` | Mô hình huấn luyện từ `gold.ml__*`, áp lại vào silver ([03 §6](03-luong-text-ban-cau-truc.md#6-nlp-và-spark-ml)) |
| Rule chất lượng + cách ly | mọi bảng | [04](04-chat-luong-du-lieu.md) |

## 9. Lịch chạy

NiFi ghi xong bảng bronze → Airflow Asset `iceberg://lakehouse/bronze/<bảng>` → DAG silver → Asset silver → DAG gold. Tên DAG `ecom__<tầng>__<chủ đề>`, mỗi DAG một file.

| Dữ liệu | Độ tươi |
|---|---|
| Danh mục, tỷ giá | hằng ngày |
| Đơn `shop` (live) | hằng giờ |
| Olist, UCI (lịch sử) | nạp một lần + chạy lại khi cần; file UCI thả theo tháng để mô phỏng nạp định kỳ |
| Kafka → bronze | 1–5 phút |
| Silver/gold sự kiện | hằng giờ |
| Mô hình ML | huấn luyện lại hằng tuần hoặc chạy tay |
