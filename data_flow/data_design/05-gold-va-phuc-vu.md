# 05 — Gold và phục vụ (Superset, chatbot, OpenMetadata)

## 1. Nguyên tắc

- **Gold là hợp đồng với người dùng.** Chatbot chỉ đọc được `gold` (`serving_user`: `SELECT` trên schema `gold`), nên mọi thứ chatbot cần trả lời phải có ở gold.
- **Một bảng trung tâm, các bảng khác tổng hợp từ nó.** `gold.ecom__orders_wide` chỉ JOIN (không tổng hợp lại theo thời gian); các bảng theo ngày/tháng tổng hợp từ bảng này hoặc từ silver, không tính lại định nghĩa chỉ số.
- **Chỉ số định nghĩa một lần**, ghi trong glossary OpenMetadata (§5) và mô tả cột dbt.
- **Tách số liệu thật và sinh thêm** bằng cột `is_synthetic` hoặc tiền tố trên dashboard.

Quy tắc chỉ số (từ bản PDF):
- **Doanh thu hàng** `items_value` = tổng `price`. **Giá trị đơn** `order_value` = `items_value` + tổng `freight_value`.
- **Số tiền khách trả** `payment_value` có thể lệch `order_value` (voucher, trả góp có lãi). Luôn để hai cột riêng.
- **Khách** = `customer_unique_id`, không phải `customer_id`.
- **Đơn hợp lệ** = `is_valid_sale = true`.

## 2. Danh sách bảng gold

| Bảng | Grain (1 dòng =) | Nguồn | Chỉ số chính | Luồng | Pha |
|---|---|---|---|---|---|
| `gold.ecom__orders_wide` | 1 đơn | silver orders, order_items, payments, reviews, customers, sessions | items/freight/order/payment value, số món, số người bán, hình thức thanh toán chính, điểm review, số ngày giao, trễ hạn, kênh/thiết bị của phiên mua, có khiếu nại | 1 (+2, 3) | P0 |
| `gold.ecom__daily_sales` | 1 ngày | orders_wide | số đơn hợp lệ, doanh thu, AOV | 1 | P0 |
| `gold.ecom__funnel_daily` | ngày × kênh × thiết bị | silver sessions | phiên, phiên xem SP, thêm giỏ, thanh toán, mua; tỷ lệ từng bước | 2 | P1 |
| `gold.ecom__product_performance` | sản phẩm × tháng | silver events + orders_wide + reviews + tickets | lượt xem, thêm giỏ, số đơn, doanh thu, **xem → mua**, điểm review TB, số khiếu nại | 1+2+3 | P1 |
| `gold.ecom__category_performance` | danh mục × tháng | product_performance | như trên, gộp theo danh mục | 1+2+3 | P1 |
| `gold.ecom__customer_360` | 1 người mua (`customer_unique_id`) | orders_wide + sessions + tickets | đơn đầu/cuối, số đơn, tổng chi, AOV, RFM, số phiên 30 ngày, lần cuối truy cập, số khiếu nại, cảm xúc TB | 1+2+3 | P1 |
| `gold.ecom__seller_scorecard` | người bán × tháng | orders_wide + order_items + tickets | doanh thu, số đơn, tỷ lệ trễ, điểm review TB, số khiếu nại | 1+3 | P1 |
| `gold.ecom__delivery_sla` | bang khách × tháng | orders_wide | số ngày giao TB/p90, tỷ lệ trễ, trễ TB | 1 | P1 |
| `gold.ecom__cx_daily` | ngày × chủ đề khiếu nại | support_tickets + reviews | số ticket, tỷ lệ tiêu cực, % ticket gắn với đơn trễ | 3 (+1) | P2 |
| `gold.ecom__order_lifecycle` | 1 đơn | order_status_history | thời gian ở mỗi trạng thái (duyệt, đóng gói, vận chuyển) | 2 | P2 |
| `gold.ecom__dq_daily` | ngày × luồng × rule | rejected, `dq_flags`, manifest generator | số dòng bị chặn/sửa/cảnh báo; đã chèn ↔ đã bắt | cả 3 | P2 |

### 2.1 `gold.ecom__orders_wide` (P0, bổ sung so với PDF)

Giữ toàn bộ cột ở bản PDF mục 4.1, thêm:

| Cột | Kiểu | Nguồn | Ý nghĩa | Pha |
|---|---|---|---|---|
| `customer_unique_id` | varchar | silver customers | Khách thật, dùng đếm khách | P0 |
| `customer_state`, `customer_city` | varchar | silver customers | Vị trí khách | P0 |
| `payment_value` | decimal(12,2) | silver payments | Tổng tiền khách trả | P1 |
| `main_payment_type` | varchar | silver payments, PR-10 | Hình thức thanh toán chính | P1 |
| `review_score` | int | silver reviews, PR-09 | Điểm review | P1 |
| `session_id`, `channel`, `device` | varchar | silver sessions (`converted`, cùng `order_id`) | Phiên dẫn tới mua | P1 |
| `n_tickets`, `has_complaint` | int, boolean | silver support_tickets | Khiếu nại liên quan | P2 |
| `is_synthetic` | boolean | silver orders | Đơn do generator tạo | P0 |

Đơn không có dòng hàng vẫn giữ, `n_items = 0`, các cột tiền = 0 (theo PDF).

### 2.2 `gold.ecom__funnel_daily` (P1)

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `session_date`, `channel`, `device` | | grain |
| `n_sessions` | bigint | phiên không phải bot |
| `n_product_view_sessions`, `n_cart_sessions`, `n_checkout_sessions`, `n_purchase_sessions` | bigint | số phiên đi tới từng bước |
| `view_rate`, `cart_rate`, `checkout_rate`, `purchase_rate` | double | so với bước trước |
| `conversion_rate` | double | `n_purchase_sessions / n_sessions` |
| `revenue` | decimal(14,2) | `order_value` của đơn từ phiên mua (join orders_wide) |

## 3. Dashboard Superset

| Dashboard | Người dùng | Bảng gold | Nội dung |
|---|---|---|---|
| **Tổng quan bán hàng** (P0) | người dùng thường, quản lý | daily_sales, orders_wide | Doanh thu, số đơn, AOV theo ngày/tháng; bản đồ theo bang; cơ cấu thanh toán |
| **Phễu và hành vi** (P1) | DA, marketing | funnel_daily, sessions qua orders_wide | Phễu theo kênh/thiết bị; xu hướng tỷ lệ chuyển đổi |
| **Sản phẩm và danh mục** (P1) | DA, BA | product/category_performance | Ma trận lượt xem × tỷ lệ mua; top sản phẩm; danh mục "xem nhiều mua ít" |
| **Giao hàng và người bán** (P1) | vận hành | delivery_sla, seller_scorecard | Bản đồ trễ hạn theo bang; xếp hạng người bán |
| **Trải nghiệm khách** (P2) | CSKH | cx_daily, orders_wide | Khiếu nại theo chủ đề; trễ hạn ↔ khiếu nại ↔ review xấu |
| **Chất lượng dữ liệu** (P2) | quản trị, nhóm data | dq_daily | Số dòng bị chặn/cảnh báo theo luồng, rule; chèn ↔ bắt |

Export dashboard lưu ở `data_flow/bi/`.

## 4. Chatbot (serving system, xuan_kien)

Chatbot dùng `serving_user` (chỉ `SELECT` gold) cho câu hỏi dữ liệu, `serving-catalog-bot` (OpenMetadata, chỉ đọc) cho câu hỏi "bảng/chỉ số này là gì".

| Câu hỏi mẫu | Bảng gold | Persona |
|---|---|---|
| "Doanh thu tháng 11/2017 bao nhiêu? So với tháng 10?" | daily_sales | người dùng thường |
| "Bang nào giao trễ nhiều nhất quý này?" | delivery_sla | người dùng thường |
| "Danh mục nào xem nhiều nhưng ít mua?" | category_performance | DA/BA |
| "Kênh nào có tỷ lệ chuyển đổi cao nhất tuần qua?" | funnel_daily | DA |
| "Khách hàng `<id>` đã mua mấy đơn, có khiếu nại gì không?" | customer_360 | CSKH (dữ liệu giả lập, không có thông tin cá nhân thật) |
| "Giao trễ có làm review xấu hơn không?" | orders_wide (`is_late` × `review_score`) | DA |
| "Hôm qua có bao nhiêu dòng dữ liệu bị loại, vì sao?" | dq_daily | quản trị |
| "`order_value` khác `payment_value` thế nào?" | glossary OpenMetadata | BA/DA/DS |

Để chatbot sinh SQL đúng: mỗi bảng và cột gold phải có mô tả (dbt `description` → OpenMetadata), nêu grain, đơn vị (BRL), múi giờ (giờ Brazil).

## 5. OpenMetadata

| Việc | Ai | Ghi chú |
|---|---|---|
| Mô tả bảng/cột gold, silver | thu_hien, luu_ly (Data Steward) | Viết trong `schema.yml` của dbt, OM quét về hằng ngày |
| **Glossary** "Thương mại điện tử" | thu_hien, luu_ly | Thuật ngữ: Đơn hợp lệ, Doanh thu hàng, Giá trị đơn, Số tiền khách trả, Khách (`customer_unique_id`), Phiên, Tỷ lệ chuyển đổi, Giao trễ, Khiếu nại. Gắn thuật ngữ vào cột gold |
| Lineage nguồn → bronze → silver → gold | tự động (dbt + quét Trino); NiFi/Spark bổ sung tay nếu cần | |
| Owner, tag `Ingest.*` ở bronze | duc_anh | [QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md) |
| Tag phân loại `Synthetic` cho bảng/cột dữ liệu sinh | thu_hien, luu_ly | Người xem biết số nào là giả lập |
