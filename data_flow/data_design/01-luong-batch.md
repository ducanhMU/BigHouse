# 01 — Luồng batch có cấu trúc

Bốn nguồn, bốn kiểu nạp khác nhau, hội tụ về cùng các bảng silver.

| Nguồn | Thị trường | Kiểu nạp NiFi | Lịch |
|---|---|---|---|
| Olist (`src-olist-db`, schema `olist`) | BR | SQL FULL/INCREMENTAL | hằng ngày |
| UCI Online Retail II (CSV theo tháng trong `landing`) | UK | Đọc file mới (`ListS3` → `FetchS3Object` → `CSVReader`) | hằng ngày |
| `shop` OLTP (`src-shop-db`, generator ghi) | VN, US | SQL INCREMENTAL theo `updated_at` | hằng giờ |
| Tỷ giá ECB | — | Gọi API (`InvokeHTTP`) | hằng ngày |

## 1. Olist (BR)

Dữ liệu và thiết kế chi tiết lấy từ bản PDF "Data Design (chuẩn hoá theo tầng)" của nhóm; ở đây ghi phần đã chỉnh.

| Bảng nguồn | Dòng | Khoá | Chế độ | Bronze |
|---|---|---|---|---|
| `olist.orders` | 99.441 | `order_id` | INCREMENTAL `updated_at` | `bronze.olist__orders` (append) |
| `olist.order_items` | 112.650 | `order_id`, `order_item_id` | INCREMENTAL | `bronze.olist__order_items` |
| `olist.order_payments` | 103.886 | `order_id`, `payment_sequential` | INCREMENTAL | `bronze.olist__order_payments` |
| `olist.order_reviews` | 99.224 | `review_id`, `order_id` | INCREMENTAL (⚠️ kiểm cột `updated_at`) | `bronze.olist__order_reviews` |
| `olist.customers` | 99.441 | `customer_id` | FULL | `bronze.olist__customers` (ghi đè) |
| `olist.sellers` | 3.095 | `seller_id` | FULL | `bronze.olist__sellers` |
| `olist.products` | 32.951 | `product_id` | FULL | `bronze.olist__products` |
| `olist.product_category_name_translation` | 71 | `product_category_name` | FULL | `bronze.olist__product_category_name_translation` |
| `olist.geolocation` | 1.000.163 | — | FULL | `bronze.olist__geolocation` |

Điểm chỉnh so với bản PDF:

| # | PDF | Chỉnh | Lý do |
|---|---|---|---|
| 1 | Bảng giao dịch "đọc FULL, ghi nối thêm" | INCREMENTAL theo `updated_at`, append | Tránh bronze phình N lần |
| 2 | Chỉ `customers` ghi đè | Mọi bảng FULL ghi đè trong một giao dịch | Hợp đồng QĐ-003 |
| 3 | Tiền `numeric(12,2)` / `decimal(10,2)` lẫn lộn | `decimal(14,2)` ở silver, kèm `_usd` | Quy ước tiền chung |
| 4 | `seller_zip_code_prefix` kiểu `int` | Chuỗi 5 ký tự ở silver | Mất số 0 đầu |
| 5 | "Các bảng còn lại chạy song song" | geolocation → customers, sellers, products → orders → items, payments, reviews | Rule tham chiếu cần bảng danh mục |
| 6 | Bảng silver `ecom__*` riêng cho Olist | Olist là **một nguồn** đổ vào bảng silver chung | Mô hình đa thị trường |
| 7 | Giờ Brazil không múi giờ | UTC + `*_date_local` | Quy ước thời gian chung |
| 8 | Lỗi gõ `dg_flags`, `update_id`, `shipping _limit_date` | `dq_flags`, `updated_at`, `shipping_limit_date` | |

Các rule R-ALL, R-ORD, R-ITM và PR-01…11 của bản PDF giữ nguyên mã, xem [04](04-chat-luong-du-lieu.md).

## 2. UCI Online Retail II (UK)

1.067.371 dòng, mỗi dòng là **một dòng hoá đơn**: `Invoice`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price`, `Customer ID`, `Country`. Bán quà tặng, phần lớn khách ở Anh, có khách ở khoảng 40 nước khác (khách sỉ).

**Cách đưa vào nguồn**: script tải file Excel gốc, tách thành **CSV theo tháng** và thả lần lượt vào `landing/uci_retail/invoices/dt=…/` (mô phỏng hệ thống cũ xuất file định kỳ). NiFi chỉ đọc file mới.

**Bronze** `bronze.uci_retail__invoices`: giữ nguyên các cột (dạng chuỗi như trong CSV) + cột kỹ thuật file.

**Đây là nguồn "bẩn thật"**, nhiều rule silver:

| Hiện tượng trong dữ liệu | Xử lý ở silver | Rule |
|---|---|---|
| `Invoice` bắt đầu bằng `C` = hoá đơn huỷ, `Quantity` âm | Tách sang `ecom__returns`, khớp với hoá đơn gốc gần nhất cùng khách + `StockCode` | R-UCI-01 |
| `StockCode` không phải sản phẩm (`POST`, `DOT`, `M`, `D`, `BANK CHARGES`, `AMAZONFEE`, `ADJUST`…) | Không tính là dòng hàng; phí vận chuyển (`POST`, `DOT`) → `freight_value` của đơn, còn lại loại khỏi doanh thu, gắn cờ | R-UCI-02 |
| `Customer ID` trống (~20–25 % dòng) | Giữ đơn, `customer_key = uci_retail:guest-<Invoice>` (khách vãng lai) | R-UCI-03 |
| `Price` = 0 hoặc âm ("Adjust bad debt") | Âm → cách ly; 0 → gắn cờ | R-UCI-04 |
| Dòng trùng hoàn toàn | Giữ 1 | PR-02 |
| Một `StockCode` nhiều `Description` khác nhau | Chọn mô tả xuất hiện nhiều nhất làm tên sản phẩm | PR-15 |
| `Country` dạng chữ (`EIRE`, `Unspecified`…) | Chuẩn hoá về mã ISO-3166 (`IE`), không rõ → NULL + cờ | R-UCI-05 |

**Hợp nhất**: một `Invoice` (không phải `C…`) = một đơn (`order_key = uci_retail:<Invoice>`), trạng thái chung `delivered` (nguồn không có vòng đời đơn); mỗi `StockCode` sản phẩm = một dòng hàng; `quantity` có thật (Olist luôn 1/dòng).

## 3. `shop` OLTP (VN, US) — generator ghi

Nền tảng mới của GlobalMart, **schema khác Olist** (cố ý): generator ở chế độ live ghi vào `src-shop-db`:

| Bảng | Khoá | Cột chính |
|---|---|---|
| `shop.customers` | `customer_id` | `market`, `full_name`, `email_hash`, `phone_hash`, `province`/`state`, `city`, `signup_ts`, `updated_at` |
| `shop.products` | `asin` | nạp từ Amazon metadata: `title`, `brand`, `category_path`, `list_price_usd`, `updated_at` |
| `shop.orders` | `order_id` (`VN-2026-000123`) | `market`, `customer_id`, `status`, `currency`, `subtotal`, `shipping_fee`, `discount`, `total`, `payment_method`, `created_at`, `paid_at`, `shipped_at`, `delivered_at`, `canceled_at`, `updated_at` |
| `shop.order_lines` | `order_id`, `line_no` | `asin`, `quantity`, `unit_price`, `line_total`, `updated_at` |
| `shop.returns` | `return_id` | `order_id`, `line_no`, `reason_code`, `requested_at`, `status`, `updated_at` |
| `shop.reviews` | `review_id` | `order_id`, `line_no`, `customer_id`, `asin`, `rating`, `title`, `body`, `created_at`, `updated_at` (review gắn đơn đã giao, [03 §1.2](03-luong-text-ban-cau-truc.md)) |

DDL đủ kiểu dữ liệu: [schemas/shop.sql](schemas/shop.sql).

Tất cả INCREMENTAL theo `updated_at` → `bronze.shop__<bảng>`. Đơn được cập nhật nhiều lần trong vòng đời (đặt → thanh toán → giao → có thể trả) nên silver phải `MERGE` theo PR-01: đây là chỗ kiểm chứng INCREMENTAL + MERGE thật sự.

Trạng thái `shop`: `pending`, `paid`, `shipped`, `delivered`, `canceled`, `returned`.

## 4. Tỷ giá ECB

ECB công bố tỷ giá tham chiếu EUR hằng ngày (XML/CSV, có lịch sử từ 1999). NiFi `InvokeHTTP` lấy file lịch sử một lần, sau đó lấy file ngày → `bronze.ecb__fx_daily` (`date`, `currency`, `rate_per_eur`).

ECB **không có VND**: dùng tỷ giá VND/USD cố định theo tháng từ file seed trong repo (ghi rõ nguồn và ngày lấy), gắn cờ `fx_source = 'seed'`. File seed: `data_flow/lakehouse/dbt/seeds/ref__vnd_usd_monthly.csv`. `rate_to_usd` cần `decimal(18,12)`: 1 VND ≈ 0,000038 USD, để 8 chữ số thập phân chỉ còn 4 chữ số có nghĩa.

Silver `ecom__fx_rates`: (`rate_date`, `currency`, `rate_to_usd`, `fx_source`), có đủ mọi ngày (cuối tuần lấy ngày làm việc trước đó).

## 5. Silver — mô hình chung cho đơn hàng

### 5.1 Trạng thái đơn chung

| Chung | Olist | UCI | shop |
|---|---|---|---|
| `placed` | `created` | — | `pending` |
| `paid` | `approved`, `invoiced`, `processing` | — | `paid` |
| `shipped` | `shipped` | — | `shipped` |
| `delivered` | `delivered` | mọi hoá đơn thường | `delivered` |
| `canceled` | `canceled`, `unavailable` | — | `canceled` |
| `returned` | — | đơn có hoá đơn `C` khớp toàn bộ | `returned` |

Silver giữ cả `status` (chung) và `source_status` (gốc).

### 5.2 `silver.ecom__orders` — 1 dòng = 1 đơn

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `order_key` | string | khoá, `<source>:<mã>` |
| `source_system`, `market`, `source_order_id` | string | |
| `customer_key` | string | |
| `status`, `source_status` | string | §5.1 |
| `purchase_ts`, `paid_ts`, `shipped_ts`, `delivered_ts`, `canceled_ts` | timestamptz (UTC) | không fill |
| `estimated_delivery_date` | date | chỉ Olist, shop |
| `purchase_date_local` | date | theo múi giờ thị trường |
| `currency` | string | |
| `items_value_local`, `freight_value_local`, `discount_local`, `order_value_local` | decimal(14,2) | |
| `fx_rate_to_usd` | decimal(18,8) | |
| `items_value_usd`, `freight_value_usd`, `discount_usd`, `order_value_usd` | decimal(14,2) | |
| `payment_method` | string | chuẩn hoá: `credit_card`, `debit_card`, `boleto`, `voucher`, `cod`, `e_wallet`, `paypal`, `bank_transfer`, `unknown` |
| `n_lines`, `n_units` | int | |
| `delivery_days`, `delay_days`, `is_late` | | như PDF; NULL nếu không áp dụng |
| `is_valid_sale` | boolean | không phải `canceled`/`returned`, không dính rule chặn doanh thu |
| `has_timestamp_issue`, `is_synthetic` | boolean | |
| `dq_flags`, cột kỹ thuật | | |

### 5.3 Các bảng silver khác của luồng batch

| Bảng | Grain | Nguồn | Ghi chú |
|---|---|---|---|
| `ecom__order_items` | 1 dòng hàng | Olist items, UCI lines, shop order_lines | `quantity`, `unit_price_local/_usd`, `line_value_local/_usd`, `product_key`, `seller_key` |
| `ecom__payments` | 1 lần thanh toán | Olist payments, shop orders | UCI không có |
| `ecom__returns` | 1 dòng trả | UCI hoá đơn `C`, shop returns | `reason_code` chỉ có ở shop |
| `ecom__customers` | 1 khách | Olist (theo `customer_unique_id`), UCI, shop | `country`, `region`, `city`, `first_seen_ts`; Olist bổ sung toạ độ theo PR-06 |
| `ecom__products` | 1 sản phẩm | Olist, UCI (từ dòng hoá đơn), Amazon metadata ([03](03-luong-text-ban-cau-truc.md)) | `title` (Olist không có → NULL), `category_l1/l2`, `brand`, `main_image_url` |
| `ecom__sellers` | 1 người bán | Olist; shop dùng `store` của Amazon metadata làm người bán | UK không có người bán (cửa hàng tự bán) |
| `ecom__geolocation` | 1 zip BR | Olist | PR-04, PR-05 |
| `ecom__fx_rates`, `ecom__markets`, `ecom__category_map` | tham chiếu | ECB + seed | |

Thứ tự chạy: tham chiếu (markets, fx, category_map, geolocation) → customers, products, sellers → orders → items, payments, returns.

## 6. Đối soát

| Kiểm | Ngưỡng |
|---|---|
| Mỗi nguồn: số đơn khác nhau ở bronze = silver + `rejected` | lệch 0 |
| UCI: tổng `Quantity × Price` hoá đơn thường − hoá đơn huỷ = doanh thu thuần silver (sau khi bỏ mã phí) | lệch 0 |
| shop: `MAX(updated_at)` nguồn − silver | ≤ 2 chu kỳ nạp |
| Tổng `order_value_usd` = Σ `order_value_local × fx_rate_to_usd` | lệch < 0,01 USD/đơn (làm tròn) |
