# 07 — Hợp đồng cho người viết generator

> Generator đã viết theo hợp đồng này: [data_flow/sources/generator/](../sources/generator/README.md). Sửa generator thì vẫn phải giữ đúng trang này.

Generator phải gửi đúng những gì ở trang này; phần ingestion và silver dựa vào đó. Hành vi (mô hình phiên, tỷ lệ, mùa vụ, kịch bản lỗi) ở [02](02-luong-streaming.md). Muốn đổi trường: sửa schema + mẫu qua PR, báo duc_anh.

## 1. Generator ghi ra những gì

| Đầu ra | Chế độ | Schema | Mẫu |
|---|---|---|---|
| Kafka `web.ga4.events` | cả 3 | [web.ga4.events.v1.json](schemas/web.ga4.events.v1.json) | [phiên mua hàng VN đủ 11 loại sự kiện](mau/web.ga4.events.jsonl) · [replay BR, UK](mau/web.ga4.events.replay.jsonl) |
| Kafka `shop.oms.order_status` | live | [shop.oms.order_status.v1.json](schemas/shop.oms.order_status.v1.json) | [4 vòng đời đơn](mau/shop.oms.order_status.jsonl) |
| PostgreSQL `src-shop-db`, schema `shop` | live | [shop.sql](schemas/shop.sql) (6 bảng) | |
| `landing/support/tickets/dt=YYYY-MM-DD/tickets-<HHMMSS>-<phiên chạy>.jsonl` | live | [support.tickets.v1.json](schemas/support.tickets.v1.json) | [3 ticket](mau/support.tickets.jsonl) |
| `landing/generator/manifest/dt=YYYY-MM-DD/run-<run_id>.json` | cả 3 | [generator.manifest.v1.json](schemas/generator.manifest.v1.json) | [1 manifest](mau/generator.manifest.json) |

Message bị chèn lỗi trông thế nào: [kich_ban_loi.jsonl](mau/kich_ban_loi.jsonl), mỗi dòng một kịch bản. Hai trường `_kich_ban`, `_giai_thich` chỉ để đọc, **không gửi vào Kafka**. S-BOT không có mẫu vì là cả phiên (hơn 200 sự kiện trong vài giây).

Mã trong file mẫu là mã minh hoạ, không có trong dữ liệu thật.

## 2. Quy tắc schema không tự kiểm được

**Sự kiện GA4**
1. Key Kafka = `user_pseudo_id`; value là một JSON UTF-8, không gửi message rỗng. `user_pseudo_id` dạng `<số ngẫu nhiên>.<epoch giây lần đầu ghé>`.
2. `ga_session_id` = epoch **giây** lúc bắt đầu phiên, đặt ở `int_value`, giống nhau ở mọi sự kiện của phiên. Mỗi phần tử `event_params` chỉ điền **một** trong `string_value` / `int_value` / `double_value`.
3. `event_timestamp` (micro giây) và `event_ts` là **cùng một thời điểm**. `event_ts` mang offset của thị trường (BR tháng 11/2017 là `-02:00`, giờ mùa hè).
4. `sent_ts` luôn là đồng hồ thật, UTC. Replay thêm `sent_sim_ts` (đồng hồ mô phỏng); live bỏ trường này. Silver tính trễ bằng `coalesce(sent_sim_ts, sent_ts) − event_ts`.
5. `ecommerce.value` = tổng `price × quantity` của `items`, **không** gồm phí vận chuyển và giảm giá; phí vận chuyển ở `ecommerce.shipping`. Tiền theo tiền thị trường, VND không có số lẻ.
6. Trước `login`, `user_id` là `null`; từ `login` trở đi mọi sự kiện của phiên đều có.

| Thị trường | `user_id` | `transaction_id` (mã gốc, **không** tiền tố) | `items[].item_id` |
|---|---|---|---|
| BR | `olist:<customer_unique_id>` (không phải `customer_id`) | `order_id` của Olist | `product_id` |
| UK | `uci_retail:<Customer ID>`; khách thiếu mã → `null` | `Invoice` (bỏ hoá đơn `C…`) | `StockCode` (bỏ mã phí, R-UCI-02) |
| VN, US | `shop:<customer_id>` | `shop.orders.order_id` | `asin` |

**Đơn `shop`**
1. Ghi đơn vào DB và **commit trước**, rồi mới gửi `purchase` và `order_status`. `purchase.transaction_id` = `order_id`; `ecommerce.value` = `subtotal`.
2. Mỗi lần đổi trạng thái: `UPDATE shop.orders` (kèm `paid_at`/`shipped_at`/…) rồi gửi một message. Message đầu của đơn có `previous_status = null`, `status = pending`.
3. Chuyển trạng thái hợp lệ: `pending → paid → shipped → delivered → returned`; huỷ được từ `pending` hoặc `paid`. Đơn `cod` đi `pending → shipped → delivered`, `paid_at` điền lúc giao.
4. `updated_at` do trigger đặt, không cần ghi. NiFi lấy dữ liệu theo cột này. **Không `DELETE`**: xoá thì lakehouse không biết.
5. Server tắt ban đêm. Trạng thái đơn và số thứ tự mã phải đọc lại từ DB khi khởi động, không giữ trong bộ nhớ.

**Ticket**: `text` lấy từ Bitext, thay **hết** `{{…}}`; mã đơn nằm trong câu, không có cột `order_id` (silver tự trích). Nhãn `intent` thật chỉ ghi vào manifest (`ticket_labels`).

**File trong `landing`**: mỗi file đẩy lên một lần là xong, tên mới cho mỗi lần; không ghi đè, không nối thêm.

**Manifest**: `events_sent` tính cả bản gửi lặp. S-NOID chỉ cần `n`; S-BOT đếm theo phiên, `session_ids` dạng `<user_pseudo_id>.<ga_session_id>`.

## 3. Kiểm trước khi gửi

```bash
pip install jsonschema
python3 data_flow/sources/generator/kiem_message.py ga4 data_flow/data_design/mau/web.ga4.events.jsonl
<generator in ra stdout> | python3 data_flow/sources/generator/kiem_message.py ga4 -      # ga4 | status | ticket | manifest
```

Tắt hết kịch bản lỗi thì phải **0 SAI**; đó là điều kiện để bật gửi thật. Bật kịch bản lỗi thì S-NOID và S-BADNAME báo SAI là đúng. Generator có cờ `--ra-thu-muc <dir>` để ghi ra thư mục và kiểm mà không cần Kafka (xem [generator/README.md](../sources/generator/README.md)).

## 4. Kết nối

Service đặt trong `data_flow/sources/compose.yml`. Mật khẩu lấy từ `.env`, không ghi vào code:

```yaml
services:
  src-generator:
    build: ./generator
    profiles: [sources]
    restart: unless-stopped
    environment:
      KAFKA_BOOTSTRAP: kafka:9092
      SHOP_DB_HOST: postgres
      SHOP_DB_NAME: src-shop-db
      SHOP_DB_USER: shop_app
      SHOP_DB_PASSWORD: ${SHOP_APP_PASSWORD}
      S3_ENDPOINT: ${S3_ENDPOINT}
      S3_ACCESS_KEY: generator
      S3_SECRET_KEY: ${S3_GENERATOR_SECRET}
```

User S3 `generator` đọc được cả `landing`, chỉ ghi được `landing/support/` và `landing/generator/`.

| Cần đọc | Lấy ở |
|---|---|
| Đơn Olist, UCI để replay | Trino `bronze.olist__*` (lô `_batch_id` mới nhất), `bronze.uci_retail__invoices` |
| Catalog VN/US | `bronze.amazon__item_metadata`; `price` là chuỗi, nhiều dòng trống → chỉ lấy dòng đọc được giá |
| Câu ticket; nội dung review | `bronze.bitext__corpus`; `bronze.amazon__reviews` |
| Tỷ giá USD → VND, tỉnh/thành VN | seed `ref__vnd_usd_monthly`, `ref__vn_provinces` |

## 5. Thứ tự nên làm

1. `replay-olist` in ra stdout, kiểm 0 SAI → gửi Kafka.
2. `replay-uci`.
3. `live-shop`: `shop.products` + `shop.customers` → đơn → `order_status` → review, trả hàng → ticket.
4. Kịch bản lỗi + manifest.
