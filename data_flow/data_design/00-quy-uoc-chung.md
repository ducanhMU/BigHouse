# 00 — Quy ước chung cho mọi luồng

Mọi bảng, topic, file thuộc lakehouse đều theo trang này. Luồng nào cần ngoại lệ thì ghi rõ trong file của luồng đó.

## 1. Đặt tên

| Đối tượng | Mẫu | Ví dụ |
|---|---|---|
| Topic Kafka | `<hệ thống nguồn>.<schema>.<thực thể>` (theo `data_flow/ingestion/kafka_topics.yaml`) | `web.tracking.events`, `oms.ecom.order_status` |
| File trong `landing` | `landing/<nguồn>/<loại>/dt=YYYY-MM-DD/<id>.<đuôi>` | `landing/support/emails/dt=2017-11-27/<message-id>.eml` |
| Bảng bronze | `bronze.<nguồn>__<bảng nguồn>` (QĐ-003) | `bronze.olist__orders`, `bronze.web__events`, `bronze.support__emails` |
| Bảng silver | `silver.ecom__<thực thể>` — theo **miền**, không theo nguồn | `silver.ecom__orders`, `silver.ecom__sessions` |
| Bảng gold | `gold.ecom__<chủ đề>` | `gold.ecom__orders_wide`, `gold.ecom__funnel_daily` |
| Cột | `snake_case`; thời điểm đuôi `_ts`, ngày đuôi `_date`, tháng `_month`; cờ đúng/sai tiền tố `is_` / `has_`; số đếm tiền tố `n_` | `purchase_ts`, `purchase_date`, `is_late`, `n_items` |

Bronze giữ **nguyên tên cột nguồn**, kể cả lỗi chính tả của Olist (`product_name_lenght`). Silver mới đổi tên.

## 2. Cột kỹ thuật

**Mọi bảng bronze** (hợp đồng QĐ-003):

| Cột | Kiểu Iceberg | Ý nghĩa |
|---|---|---|
| `_ingest_ts` | `timestamptz` (UTC) | Lúc NiFi ghi dòng |
| `_source` | `string` | Nguồn gốc dòng: `pg:src-olist-db/olist.orders`, `kafka:web.tracking.events`, `s3:landing/support/emails` |
| `_batch_id` | `string` | Mã lần nạp: `<bảng>-<yyyyMMddHHmmss>-<8 ký tự ngẫu nhiên>`, sắp theo thời gian |
| `_op` | `string` | `I` (nạp thường, streaming, file), `U`/`D` (CDC — chưa dùng) |
| `_op_ts` | `timestamptz` | Thời điểm commit ở nguồn (CDC); để NULL với nạp thường |

Thêm theo loại nguồn:

| Nguồn | Cột thêm |
|---|---|
| Kafka | `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_ts` (timestamp do Kafka gán), `_raw` (nguyên văn message) |
| File | `_file_path`, `_file_size`, `_file_modified_ts` |

**Mọi bảng silver**: giữ `_ingest_ts`, `_source`, `_batch_id` của dòng bronze được chọn, thêm:

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `dq_flags` | `array<string>` | Mã rule P2 (đã sửa) và P3 (cảnh báo) dòng này dính. Mảng rỗng = sạch ([04](04-chat-luong-du-lieu.md)) |
| `_silver_ts` | `timestamptz` | Lúc job silver ghi dòng |

**Gold** không mang cột kỹ thuật của từng dòng; mỗi bảng có `_gold_ts` (lúc dbt build).

## 3. Khoá dùng chung (conformed keys)

Đây là thứ làm ba luồng "nói cùng một ngôn ngữ". Generator, job silver và model gold **bắt buộc** dùng đúng các khoá này.

| Khoá | Nghĩa | Lưu ý |
|---|---|---|
| `order_id` | Mã đơn (32 ký tự hex của Olist) | Đơn do generator tạo: `syn` + 29 ký tự hex — cùng độ dài, phân biệt được |
| `customer_id` | Mã khách **theo từng đơn** (Olist cấp mới mỗi đơn) | **Không dùng để đếm khách** |
| `customer_unique_id` | Mã **người mua thật** | Đếm khách, customer 360, gắn với phiên đăng nhập |
| `anonymous_id` | Mã trình duyệt/thiết bị của người chưa đăng nhập | Chỉ có ở luồng 2. Một người có thể có nhiều `anonymous_id` |
| `product_id`, `seller_id` | Mã sản phẩm, người bán | Generator chỉ lấy từ danh mục có sẵn (trừ kịch bản lỗi cố ý) |
| `zip_code_prefix` | 5 chữ số đầu mã bưu chính Brazil | Luôn là **chuỗi 5 ký tự**, đệm 0 bên trái (`01310`), không bao giờ là số |
| `product_category` | Tên danh mục tiếng Bồ Đào Nha (khoá) | Tên tiếng Anh là thuộc tính, lấy qua bảng dịch |

Dữ liệu sinh thêm (không có trong Olist gốc) luôn có `is_synthetic = true` ở silver và gold, để phân tích được riêng dữ liệu thật.

## 4. Thời gian

⚠️ Cần chốt. Đề xuất:

| Loại | Quy ước | Lý do |
|---|---|---|
| **Thời gian nghiệp vụ** (lúc đặt, lúc giao, lúc xem trang…) | `timestamp` **không múi giờ**, theo giờ Brazil `America/Sao_Paulo` | Olist gốc đã là giờ địa phương không kèm múi giờ; tổng hợp "theo ngày" phải theo ngày của khách |
| Sự kiện Kafka | Producer gửi ISO-8601 **có** offset (`2017-11-24T21:15:03.120-02:00`); silver đổi về giờ Brazil không múi giờ | Không mơ hồ khi truyền, thống nhất khi lưu |
| **Thời gian kỹ thuật** (`_ingest_ts`, `_silver_ts`, `sent_ts`) | `timestamptz` UTC | Đo độ trễ, đối soát hệ thống |

Ba mốc thời gian của sự kiện streaming:
- `event_ts`: lúc sự kiện **xảy ra** theo đồng hồ mô phỏng (có thể là năm 2017). Dùng cho mọi phân tích nghiệp vụ.
- `sent_sim_ts`: lúc generator **gửi** theo đồng hồ mô phỏng. `sent_sim_ts − event_ts` lớn là sự kiện đến trễ.
- `sent_ts`: lúc generator **gửi** theo đồng hồ thật (UTC). Dùng đo độ trễ pipeline (`_ingest_ts − sent_ts`).

## 5. Tiền, số, chuỗi

| Loại | Quy ước |
|---|---|
| Tiền | `decimal(12,2)`, đơn vị **BRL** (không quy đổi). Tổng ở gold `decimal(14,2)` |
| Tỷ lệ | `double`, giá trị 0–1 (không nhân 100) |
| Chuỗi | Silver: `trim`, chuỗi rỗng → NULL (R-ALL-04) |
| Thành phố | Silver: chữ thường, bỏ dấu (`sao paulo`) |
| Bang | Silver: 2 chữ cái viết hoa, thuộc 27 bang Brazil |
| Giá trị liệt kê (`status`, `event_type`, `payment_type`…) | Chữ thường, `snake_case`; danh sách hợp lệ ghi trong file luồng và kiểm bằng test `accepted_values` ở gold |

## 6. Cách ghi và partition

| Tầng | Loại bảng | Cách ghi | Partition |
|---|---|---|---|
| Bronze | Nạp FULL (danh mục) | Ghi đè cả bảng trong một giao dịch | `day(_ingest_ts)` |
| Bronze | INCREMENTAL, streaming, file | Chỉ append | `day(_ingest_ts)` |
| Silver | Danh mục (customers, products…) | Overwrite cả bảng từ lô bronze mới nhất | không / nhỏ |
| Silver | Giao dịch (orders, items…) | `MERGE` theo khoá chính, chọn bản theo PR-01 | `month(purchase_date)` |
| Silver | Sự kiện | `MERGE` theo `event_id` | `day(event_date)` |
| Gold | Bảng tổng hợp theo ngày/tháng | dbt `incremental` (`merge`) hoặc `table` nếu nhỏ | theo ngày/tháng nghiệp vụ |

**Đọc bronze theo mốc:** job silver nhớ `_batch_id` lớn nhất đã xử lý (lưu trong bảng `silver.ecom__job_state`, hoặc biến Airflow) và chỉ đọc các lô mới hơn. Chạy lại một lô bất kỳ phải cho cùng kết quả (idempotent).

## 7. Lịch chạy và tín hiệu

- NiFi ghi xong một bảng bronze → phát Airflow **Asset** `iceberg://lakehouse/bronze/<bảng>`.
- DAG silver lên lịch theo Asset; DAG gold lên lịch theo Asset của silver (`iceberg://lakehouse/silver/<bảng>`). Không đoán giờ.
- Tên DAG: `<miền>__<tầng>__<chủ đề>` (ví dụ `ecom__silver__orders`, `ecom__gold__sales`). Mỗi DAG một file.

| Luồng | Độ tươi mục tiêu |
|---|---|
| Batch danh mục | Hằng ngày |
| Batch giao dịch | Hằng giờ (chế độ live), hằng ngày (dữ liệu gốc) |
| Streaming → bronze | 1–5 phút |
| Streaming → silver/gold | Hằng giờ (đủ cho dashboard; không làm real-time ở gold) |
| Tài liệu | Hằng giờ |
