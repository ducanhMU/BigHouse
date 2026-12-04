# 04 — Chất lượng dữ liệu: rule, cách ly, cờ

Một khung chung cho cả ba luồng. Rule của luồng 1 lấy từ bản PDF của nhóm (giữ nguyên mã); rule của luồng 2 và 3 thêm mới theo cùng cách.

## 1. Mức xử lý

| Mức | Tên | Khi nào | Hành động | Dòng có vào silver? |
|---|---|---|---|---|
| **P1** | Chặn | Không dùng được: khoá rỗng, giá trị bắt buộc không ép được kiểu, giá trị ngoài miền không suy ra được | Đưa vào `silver.ecom__rejected` kèm mã rule | Không |
| **P2** | Sửa | Sai nhưng có cách sửa xác định (định dạng, giá trị thiếu có quy tắc fill) | Sửa tự động, ghi mã rule vào `dq_flags` | Có (giá trị đã sửa) |
| **P3** | Cảnh báo | Bất thường nhưng không chắc sai | Giữ nguyên, ghi mã rule vào `dq_flags`, đếm trên dashboard DQ | Có (giá trị gốc) |

Nguyên tắc chọn mức:
- Bảng giao dịch **không loại dòng chỉ vì thiếu tham chiếu** → P3.
- **Không bao giờ fill mốc thời gian.** Mốc thiếu hay lệch chỉ được P3.
- Sự kiện hành vi: lỗi làm mất khả năng xác định sự kiện (không có id, không có thời gian) mới là P1; còn lại P3 để không làm méo phễu.

## 2. Rule áp dụng mọi bảng

| Mã | Loại | Rule | Mức | Hành động |
|---|---|---|---|---|
| R-ALL-01 | Kiểm tra | Cột khoá chính NULL hoặc rỗng | P1 | Cách ly |
| R-ALL-02 | Kiểu | Cột bắt buộc không ép được sang kiểu đích (timestamp, số) | P1 | Cách ly |
| R-ALL-03 | Kiểu | Cột không bắt buộc không ép được kiểu | P3 | Đặt NULL, gắn cờ |
| R-ALL-04 | Làm sạch | Trim chuỗi, chuỗi rỗng → NULL | P2 | Sửa (không ghi vào `dq_flags`, vì dòng nào cũng có) |
| R-ALL-05 | Chuẩn hoá | Zip: `lpad(…, 5, '0')`. Thành phố: chữ thường, bỏ dấu. Bang: chữ hoa | P2 | Sửa |
| R-ALL-06 | Kiểm tra | Zip sau khi đệm không đúng 5 chữ số, hoặc bang không thuộc 27 bang Brazil | P3 | Gắn cờ |
| R-ALL-07 | Trùng | Nhiều bản ghi cùng khoá | — | Áp PR-01 |

## 3. Rule riêng theo luồng

### Luồng 1 — batch (từ bản PDF)

| Mã | Bảng | Rule | Mức | Hành động |
|---|---|---|---|---|
| R-ORD-01 | orders | `order_purchase_timestamp` NULL | P1 | Cách ly |
| R-ORD-02 | orders | `order_status` không thuộc 8 giá trị | P3 | Gắn cờ, `is_valid_sale = false` |
| R-ORD-03 | orders | Hai phiên bản cùng `updated_at`, khác trạng thái | — | Áp PR-03 |
| R-ORD-04 | orders | `status = 'delivered'` nhưng thiếu `delivered_customer_ts` hoặc `approved_ts` | P3 | Gắn cờ, `has_timestamp_issue = true`, không fill |
| R-ORD-05 | orders | Mốc thời gian ngược thứ tự (duyệt trước đặt, nhận trước đặt, giao vận chuyển trước duyệt) | P3 | Gắn cờ, `has_timestamp_issue = true`; `delivery_days`, `delay_days` để NULL |
| R-ORD-06 | orders | `customer_id` không có trong `silver.ecom__customers` | P3 | Gắn cờ |
| R-ITM-01 | order_items | `price` NULL hoặc < 0 | P1 | Cách ly |
| R-ITM-02 | order_items | `freight_value` < 0 | P1 | Cách ly |
| R-ITM-03 | order_items | `freight_value` NULL | P2 | Đặt 0 |
| R-ITM-04 | order_items | `price = 0` | P3 | Gắn cờ |
| R-ITM-05 | order_items | `order_id`, `product_id` hoặc `seller_id` không có trong bảng silver tương ứng | P3 | Gắn cờ, giữ dòng |
| R-PAY-01 | order_payments | `payment_type = 'not_defined'` hoặc ngoài 5 giá trị | P3 | Gắn cờ |
| R-PAY-02 | order_payments | `payment_value` < 0 | P1 | Cách ly |
| R-PRD-01 | products | Kích thước/khối lượng thiếu | P2 | Fill theo PR-08, gắn cờ |

### Luồng 2 — streaming

| Mã | Bảng | Rule | Mức | Hành động |
|---|---|---|---|---|
| R-EVT-01 | events | Thiếu `event_id` hoặc `session_id` | P1 | Cách ly |
| R-EVT-02 | events | `event_ts` NULL hoặc không đọc được | P1 | Cách ly |
| R-EVT-03 | events | `event_type` ngoài danh sách | P3 | Gắn cờ, không tính vào phễu |
| R-EVT-04 | events | Trùng `event_id` | — | Áp PR-12 |
| R-EVT-05 | events | Đến trễ: `sent_sim_ts − event_ts` > 1 giờ (cùng đồng hồ mô phỏng) | P3 | Gắn cờ, `is_late_arrival = true` |
| R-EVT-06 | events | `event_ts − sent_sim_ts` > 5 phút (sự kiện "ở tương lai") | P3 | Gắn cờ |
| R-EVT-07 | events | `product_id` không có trong `silver.ecom__products` | P3 | Gắn cờ |
| R-EVT-08 | events | `purchase` có `order_id` không có trong `silver.ecom__orders` sau 2 chu kỳ nạp | P3 | Gắn cờ; vào báo cáo đối soát |
| R-EVT-09 | events | Thiếu trường bắt buộc theo `event_type` ([02 §6.1](02-luong-streaming-hanh-vi.md#61-webtrackingevents--cấu-trúc-chung-envelope)) | P3 | Gắn cờ |
| R-SES-01 | sessions | Phiên > 200 sự kiện, hoặc trung vị khoảng cách giữa các sự kiện < 1 giây | P3 | `is_bot = true`, loại khỏi phễu |
| R-OSE-01 | order_status_history | Đổi trạng thái ngược vòng đời (ví dụ `delivered` → `approved`) | P3 | Gắn cờ |
| R-OSE-02 | order_status_history | Trạng thái cuối khác `silver.ecom__orders.status` sau 24 giờ | P3 | Gắn cờ; vào báo cáo đối soát |

### Luồng 3 — tài liệu

| Mã | Bảng | Rule | Mức | Hành động |
|---|---|---|---|---|
| R-TKT-01 | support_tickets | Không tìm được mã đơn hợp lệ | P3 | Gắn cờ, giữ ticket (chưa gắn đơn) |
| R-TKT-02 | support_tickets | Thân email rỗng hoặc không đọc được | P1 | Cách ly |
| R-TKT-03 | support_tickets | Mã đơn tìm được nhưng không có trong `silver.ecom__orders` | P3 | Gắn cờ |
| R-CAT-01 | products (catalog) | JSON hỏng | P1 | Cách ly |
| R-CAT-02 | products (catalog) | `product_id` không có trong danh mục | P3 | Gắn cờ |

## 4. Priority rule (chọn bản ghi / giá trị nào)

| Mã | Áp dụng | Tình huống | Thứ tự ưu tiên |
|---|---|---|---|
| PR-01 | Mọi bảng silver | Nhiều bản bronze cùng khoá | `updated_at` mới nhất → `_ingest_ts` mới nhất → `_batch_id` lớn nhất |
| PR-02 | order_reviews, geolocation | Dòng trùng hoàn toàn | Giữ 1, bỏ còn lại (không tính lỗi) |
| PR-03 | orders | Cùng `updated_at`, khác `status` | `canceled` = `unavailable` → `delivered` → `shipped` → `invoiced` → `processing` → `approved` → `created` |
| PR-04 | geolocation | Nhiều toạ độ cho một zip | Chỉ điểm trong lãnh thổ Brazil → trung vị lat/lng → không còn điểm thì NULL |
| PR-05 | geolocation | Nhiều tên thành phố/bang cho một zip | Giá trị (đã chuẩn hoá) xuất hiện nhiều nhất → theo thứ tự chữ cái |
| PR-06 | customers, sellers | Thành phố, bang, toạ độ | Giá trị của chính bảng → `silver.ecom__geolocation` theo zip → NULL. Toạ độ chỉ có nguồn 2 |
| PR-07 | products | Tên danh mục tiếng Anh | Bảng dịch → bảng bổ sung tay trong job → `unknown` |
| PR-08 | products | Khối lượng, kích thước thiếu | Nguồn → trung vị cùng danh mục → trung vị toàn bộ |
| PR-09 | gold.orders_wide | Một đơn nhiều review | `answered_ts` mới nhất → `created_ts` mới nhất → `review_id` lớn nhất |
| PR-10 | gold.orders_wide | Nhiều hình thức thanh toán | `payment_value` lớn nhất → `payment_sequential` nhỏ nhất |
| PR-11 | gold.customer_360 | Một người mua nhiều địa chỉ | Địa chỉ ở đơn `purchase_ts` mới nhất → `order_id` lớn nhất |
| PR-12 | events | Trùng `event_id` | Giữ bản `_ingest_ts` sớm nhất (lần đến đầu tiên) |
| PR-13 | support_tickets | Trùng `Message-ID` | Giữ bản `_file_modified_ts` sớm nhất |
| PR-14 | products (catalog) | Nhiều `doc_version` | `doc_version` lớn nhất → `_ingest_ts` mới nhất |

## 5. Bảng cách ly và cột cờ

**`silver.ecom__rejected`**: dùng chung cho cả ba luồng. 1 dòng = 1 bản ghi bronze bị một hoặc nhiều rule P1 chặn. Không xoá, để biết vì sao bị loại, nạp lại được sau khi sửa rule/nguồn, và chứng minh không dòng nào biến mất.

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `source_table` | string | Bảng bronze gốc, ví dụ `bronze.olist__orders` |
| `flow` | string | `batch` / `streaming` / `documents` |
| `record_key` | string | Khoá của dòng; NULL nếu chính khoá bị rỗng |
| `rule_codes` | array<string> | Các rule P1 dòng vi phạm |
| `reason` | string | Mô tả ngắn, ví dụ "order_id rỗng" |
| `raw_record` | string | Cả dòng bronze dạng JSON |
| `_batch_id`, `_ingest_ts` | | Lần nạp, lúc vào bronze |
| `rejected_at` | timestamptz | Lúc bị cách ly |

Partition theo `flow`, `day(rejected_at)`.

**`dq_flags`**: cột `array<string>` trong mọi bảng silver, chứa mã P2/P3. Gold tính tỷ lệ cờ bằng `cardinality(filter(dq_flags, x -> x = 'R-ORD-05'))`, hoặc dùng bảng `gold.ecom__dq_daily`.

## 6. Đối chiếu "chèn lỗi ↔ bắt được"

Generator ghi manifest các lỗi đã chèn ([02 §5](02-luong-streaming-hanh-vi.md#5-kịch-bản-kiểm-soát-chèn-lỗi-có-chủ-đích)). Gold so manifest với kết quả silver:

| Kịch bản | Đã chèn | Đã bắt (rule) | Tỷ lệ bắt | Đạt nếu |
|---|---|---|---|---|
| S-DUP | n bản trùng | số bản PR-12 bỏ | | = 100 % |
| S-NOID | n | số dòng R-EVT-01 trong `rejected` | | = 100 % |
| S-BOT | n phiên | số phiên `is_bot` | | ≥ 95 % (rule heuristic) |
| … | | | | |

Bảng này nằm trong `gold.ecom__dq_daily` và dashboard DQ. Đây là bằng chứng cụ thể cho câu hỏi "downstream có bắt được lỗi không".

## 7. Test ở gold (dbt)

Mọi bảng gold có test tối thiểu: `unique` + `not_null` trên khoá grain, `accepted_values` cho cột liệt kê, `expression_is_true` cho ràng buộc số (`order_value = items_value + freight_value`, `>= 0`), `relationships` cho khoá tham chiếu chính. Test lỗi thì DAG gold dừng, không ghi đè bảng cũ.
