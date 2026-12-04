# 04 — Chất lượng dữ liệu: rule, cách ly, cờ

Một khung chung cho mọi nguồn. Rule của Olist giữ nguyên mã từ bản PDF của nhóm; nguồn mới thêm rule theo cùng cách. Nhiều nguồn khác nhau → nhiều loại lỗi khác nhau → đây là chỗ thể hiện xử lý dữ liệu.

## 1. Mức xử lý

| Mức | Tên | Khi nào | Hành động | Vào silver? |
|---|---|---|---|---|
| **P1** | Chặn | Không dùng được: khoá rỗng, giá trị bắt buộc không ép được kiểu, giá trị ngoài miền không suy ra được | `silver.ecom__rejected` kèm mã rule | Không |
| **P2** | Sửa | Sai nhưng sửa được theo quy tắc xác định | Sửa, ghi mã vào `dq_flags` | Có (đã sửa) |
| **P3** | Cảnh báo | Bất thường, không chắc sai | Giữ nguyên, ghi mã vào `dq_flags`, đếm ở `gold.dq__*` | Có (gốc) |

Nguyên tắc: bảng giao dịch không loại dòng chỉ vì thiếu tham chiếu (P3); **không bao giờ fill mốc thời gian**; sự kiện chỉ P1 khi mất khả năng định danh (không id, không thời gian).

## 2. Rule chung mọi bảng

| Mã | Rule | Mức | Hành động |
|---|---|---|---|
| R-ALL-01 | Khoá chính NULL/rỗng | P1 | Cách ly |
| R-ALL-02 | Cột bắt buộc không ép được kiểu (thời gian, số) | P1 | Cách ly |
| R-ALL-03 | Cột không bắt buộc không ép được kiểu | P3 | NULL + cờ |
| R-ALL-04 | Trim, chuỗi rỗng → NULL | P2 | Sửa (không ghi cờ) |
| R-ALL-05 | Chuẩn hoá địa chỉ: zip BR đệm 5 số, thành phố thường + bỏ dấu, vùng/bang theo danh mục của thị trường | P2 | Sửa |
| R-ALL-06 | Zip/vùng/quốc gia không hợp lệ sau chuẩn hoá | P3 | Cờ |
| R-ALL-07 | Nhiều bản ghi cùng khoá | — | PR-01 |
| R-ALL-08 | Tiền tệ không có tỷ giá cho ngày giao dịch (kể cả sau khi lùi ngày) | P3 | `*_usd` NULL + cờ |
| R-ALL-09 | Thời điểm nghiệp vụ ở tương lai so với lúc nạp | P3 | Cờ |

## 3. Rule riêng theo nguồn

### Olist (từ bản PDF)

| Mã | Bảng | Rule | Mức | Hành động |
|---|---|---|---|---|
| R-ORD-01 | orders | `order_purchase_timestamp` NULL | P1 | Cách ly |
| R-ORD-02 | orders | Trạng thái nguồn ngoài danh sách | P3 | Cờ, `is_valid_sale = false` |
| R-ORD-03 | orders | Cùng `updated_at`, khác trạng thái | — | PR-03 |
| R-ORD-04 | orders | `delivered` nhưng thiếu mốc giao/duyệt | P3 | Cờ, `has_timestamp_issue` |
| R-ORD-05 | orders | Mốc thời gian ngược thứ tự | P3 | Cờ, `delivery_days`/`delay_days` NULL |
| R-ORD-06 | orders | `customer_key` không có trong `ecom__customers` | P3 | Cờ |
| R-ITM-01 | items | Giá NULL hoặc < 0 | P1 | Cách ly |
| R-ITM-02 | items | Phí vận chuyển < 0 | P1 | Cách ly |
| R-ITM-03 | items | Phí vận chuyển NULL | P2 | Đặt 0 |
| R-ITM-04 | items | Giá = 0 | P3 | Cờ |
| R-ITM-05 | items | Tham chiếu đơn/sản phẩm/người bán không tồn tại | P3 | Cờ, giữ dòng |
| R-PAY-01 | payments | `payment_type` lạ hoặc `not_defined` | P3 | Cờ, `payment_method = 'unknown'` |
| R-PRD-01 | products | Kích thước/khối lượng thiếu | P2 | PR-08, cờ |

### UCI Online Retail II

| Mã | Rule | Mức | Hành động |
|---|---|---|---|
| R-UCI-01 | `Invoice` bắt đầu bằng `C` (huỷ) | — | Sang `ecom__returns`, khớp hoá đơn gốc theo PR-16; không khớp được → cờ R-UCI-06 |
| R-UCI-02 | `StockCode` là mã phí/điều chỉnh (`POST`, `DOT`, `M`, `D`, `BANK CHARGES`, `AMAZONFEE`, `ADJUST`, `C2`, `PADS`…) | P2 | Không thành dòng hàng; phí vận chuyển → `freight_value`, còn lại loại khỏi doanh thu |
| R-UCI-03 | `Customer ID` trống | P2 | `customer_key = uci_retail:guest-<Invoice>`, `is_guest = true` |
| R-UCI-04 | `Price` < 0 | P1 | Cách ly |
| R-UCI-05 | `Price` = 0 hoặc `Quantity` = 0 | P3 | Cờ |
| R-UCI-06 | Hoá đơn huỷ không khớp được hoá đơn gốc (gốc nằm trước kỳ dữ liệu) | P3 | Cờ, giữ ở `ecom__returns` |
| R-UCI-07 | `Country` không chuẩn hoá được về ISO-3166 | P3 | NULL + cờ |
| R-UCI-08 | `Quantity` âm ở hoá đơn **không** phải `C` | P3 | Cờ (điều chỉnh tồn kho, không phải bán) |

### `shop` (generator)

| Mã | Rule | Mức | Hành động |
|---|---|---|---|
| R-SHP-01 | `total` ≠ `subtotal + shipping_fee − discount` | P3 | Cờ, giữ `total` |
| R-SHP-02 | `line_total` ≠ `quantity × unit_price` | P3 | Cờ |
| R-SHP-03 | Trạng thái lùi (ví dụ `delivered` → `paid`) giữa hai lần nạp | P3 | Cờ, giữ trạng thái theo PR-01 |

### Sự kiện (GA4, REES46)

| Mã | Bảng | Rule | Mức | Hành động |
|---|---|---|---|---|
| R-EVT-01 | events | Thiếu `event_id`, `user_pseudo_id` hoặc `ga_session_id` | P1 | Cách ly |
| R-EVT-02 | events | `event_ts` NULL / không đọc được | P1 | Cách ly |
| R-EVT-03 | events | `event_name` ngoài danh sách | P3 | Cờ, không tính phễu |
| R-EVT-04 | events | Trùng `event_id` | — | PR-12 |
| R-EVT-05 | events | `sent_sim_ts − event_ts` > 1 giờ | P3 | `is_late_arrival` |
| R-EVT-06 | events | `event_ts − sent_sim_ts` > 5 phút | P3 | Cờ |
| R-EVT-07 | event_items | `item_id` không có trong `ecom__products` | P3 | Cờ |
| R-EVT-08 | events | `purchase` có mã đơn không có trong `ecom__orders` sau 2 chu kỳ nạp | P3 | Cờ, báo cáo đối soát |
| R-EVT-09 | events | Thiếu tham số bắt buộc theo `event_name`, hoặc tham số sai kiểu (S-DRIFT) | P3 | Cờ; ép kiểu được thì P2 |
| R-SES-01 | sessions | > 200 sự kiện hoặc trung vị khoảng cách < 1 giây | P3 | `is_bot`, loại khỏi phễu |
| R-OSE-01 | status history | Đổi trạng thái ngược vòng đời | P3 | Cờ |
| R-OSE-02 | status history | Trạng thái cuối ≠ `ecom__orders.status` sau 24 giờ | P3 | Cờ, đối soát |

### Text và metadata

| Mã | Bảng | Rule | Mức | Hành động |
|---|---|---|---|---|
| R-REV-01 | reviews | `rating` ngoài 1–5 | P1 | Cách ly |
| R-REV-02 | reviews | Cả `title` và `body` rỗng | P3 | Cờ, không chấm cảm xúc |
| R-REV-03 | reviews | Text quá ngắn (< 3 từ) hoặc toàn ký tự lặp/spam | P3 | Cờ, loại khỏi tập huấn luyện |
| R-REV-04 | reviews | `parent_asin` không có trong metadata đã nạp | P3 | Cờ |
| R-TKT-01 | tickets | Không tìm được mã đơn hợp lệ trong text | P3 | Cờ, ticket chưa gắn đơn |
| R-TKT-02 | tickets | Text rỗng | P1 | Cách ly |
| R-TKT-03 | tickets | Mã đơn không có trong `ecom__orders` | P3 | Cờ |
| R-META-01 | products | Dòng JSON hỏng | P1 | Cách ly |
| R-META-02 | products | `price` không phải số (chuỗi lạ, khoảng giá "10.99 - 15.99") | P2 | Lấy cận dưới / NULL + cờ |
| R-META-03 | products | Không ánh xạ được danh mục chung | P3 | `category_l1 = 'unknown'`, cờ |

## 4. Priority rule

| Mã | Áp dụng | Tình huống | Thứ tự ưu tiên |
|---|---|---|---|
| PR-01 | mọi bảng | Nhiều bản cùng khoá | `updated_at` mới nhất → `_ingest_ts` mới nhất → `_batch_id` lớn nhất |
| PR-02 | reviews, geolocation, UCI | Trùng hoàn toàn | Giữ 1 |
| PR-03 | Olist orders | Cùng `updated_at`, khác trạng thái | `canceled`=`unavailable` → `delivered` → `shipped` → `invoiced` → `processing` → `approved` → `created` |
| PR-04 | geolocation | Nhiều toạ độ / zip | Điểm trong Brazil → trung vị |
| PR-05 | geolocation | Nhiều tên / zip | Phổ biến nhất → chữ cái |
| PR-06 | customers, sellers BR | Thành phố, bang, toạ độ | Chính bảng → geolocation theo zip → NULL |
| PR-07 | products Olist | Tên danh mục tiếng Anh | Bảng dịch → bổ sung tay → `unknown` |
| PR-08 | products Olist | Kích thước thiếu | Nguồn → trung vị cùng danh mục → trung vị chung |
| PR-09 | gold | Đơn nhiều review | `answered_ts` → `created_ts` mới nhất → `review_key` |
| PR-10 | gold | Nhiều hình thức thanh toán | `payment_value` lớn nhất → thứ tự nhỏ nhất |
| PR-11 | gold journey | Khách nhiều địa chỉ | Địa chỉ ở đơn mới nhất |
| PR-12 | events | Trùng `event_id` | Bản `_ingest_ts` sớm nhất |
| PR-13 | tickets | Trùng mã ticket | Bản sớm nhất |
| PR-14 | products Amazon | Nhiều bản metadata | `_ingest_ts` mới nhất |
| PR-15 | products UCI | Một `StockCode` nhiều `Description` | Mô tả phổ biến nhất → mới nhất |
| PR-16 | returns UCI | Ghép hoá đơn huỷ với hoá đơn gốc | Cùng khách + `StockCode`, hoá đơn gốc gần nhất **trước** ngày huỷ, số lượng gốc ≥ số lượng huỷ |

## 5. Bảng cách ly và cờ

**`silver.ecom__rejected`** (chung mọi nguồn): `source_table`, `source_system`, `market`, `record_key`, `rule_codes` (array), `reason`, `raw_record` (JSON), `_batch_id`, `_ingest_ts`, `rejected_at`. Partition `source_system`, `day(rejected_at)`. Không xoá: để biết vì sao loại, nạp lại được, và chứng minh không dòng nào biến mất (bronze = silver + rejected).

**`dq_flags`**: `array<string>` trong mọi bảng silver, chứa mã P2/P3.

## 6. Đối chiếu chèn lỗi ↔ bắt được

Generator ghi manifest lỗi đã chèn ([02 §5](02-luong-streaming.md#5-kịch-bản-chèn-lỗi-có-kiểm-soát)); `gold.dq__injected_vs_detected` so với kết quả silver:

| Kịch bản | Đã chèn | Đã bắt (rule) | Đạt nếu |
|---|---|---|---|
| S-DUP | n | PR-12 bỏ n bản | 100 % |
| S-NOID | n | R-EVT-01 trong `rejected` | 100 % |
| S-LATE | n | `is_late_arrival` | 100 % |
| S-BOT | n phiên | `is_bot` | ≥ 95 % (heuristic) |
| S-ORPHAN | n | R-EVT-08 | 100 % |

Lỗi của dữ liệu **thật** (UCI, Olist, Amazon) không có manifest: đo bằng số dòng dính từng rule theo thời gian (`gold.dq__daily`).

## 7. Test ở gold (dbt)

`unique` + `not_null` trên khoá grain, `accepted_values` cho cột liệt kê, `expression_is_true` cho ràng buộc số (`order_value = items_value + freight_value − discount`, `>= 0`), `relationships` cho khoá chính. Test lỗi thì DAG dừng, không ghi đè bảng cũ.
