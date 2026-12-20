# 02 — Luồng streaming: hành vi người dùng và trạng thái đơn

## 1. Mục tiêu

Không nguồn đơn hàng nào (Olist, UCI) có hành vi trước khi mua: lượt xem, tìm kiếm, giỏ hàng, người xem mà không mua. Luồng này **sinh hành vi có kiểm soát cho cả 4 thị trường**, theo **schema export của Google Analytics 4 (GA4)**: một chuẩn thật trong ngành, có cấu trúc lồng nhau (mảng tham số, mảng sản phẩm), nên vừa là streaming vừa là bán cấu trúc.

Câu hỏi trả lời được (kết hợp luồng 1, 3): phễu chuyển đổi theo thị trường/kênh/thiết bị, sản phẩm xem nhiều mua ít, từ khoá tìm kiếm không ra kết quả, hành trình khách trước khi mua, đặc trưng phiên cho mô hình dự đoán mua.

## 2. Generator

Service Python `data_flow/sources/generator/` (`src-generator`, profile `sources`), cấu hình riêng từng thị trường. Ba chế độ:

| Chế độ | Thị trường | Đồng hồ | Phiên có mua | Ghi ra |
|---|---|---|---|---|
| **replay-olist** | BR | Lịch sử, ví dụ 01–30/11/2017 (có Black Friday) | Dựng **quanh đơn thật** của Olist: `purchase` mang đúng mã đơn, sản phẩm, giá, khách | Kafka |
| **replay-uci** | UK | Lịch sử, ví dụ 01–30/11/2010 (mùa quà Giáng sinh) | Dựng quanh hoá đơn UCI | Kafka |
| **live-shop** | VN, US | **Thời gian thật** | Tạo đơn mới, **ghi vào `src-shop-db`** rồi phát `purchase`; tiến trạng thái đơn theo thời gian | Kafka + `src-shop-db` + ticket vào `landing` ([03](03-luong-text-ban-cau-truc.md)) |

Phiên không mua sinh thêm theo tỷ lệ chuyển đổi của thị trường. Như vậy mọi `purchase` đều join được với `silver.ecom__orders`.

### 2.1 Cấu hình theo thị trường (gợi ý, chỉnh sau EDA)

```yaml
# data_flow/sources/generator/config.yaml
seed: 42
markets:
  VN:
    timezone: Asia/Ho_Chi_Minh
    currency: VND
    locale: vi_VN                 # Faker: tên, địa chỉ, tỉnh (34 đơn vị hành chính từ 07/2025)
    catalog: amazon               # sản phẩm lấy từ Amazon metadata, giá USD quy đổi VND, làm tròn nghìn
    payment_mix: {cod: .45, e_wallet: .30, bank_transfer: .15, credit_card: .10}
    device_mix:  {mobile_app: .60, mobile_web: .30, desktop: .10}
    peaks: [{date: "11-11", x: 4}, {date: "12-12", x: 3.5}, {lunar: tet, x: 0.4}]
    conversion_rate: 0.018
    search_language: vi           # từ khoá tìm kiếm tiếng Việt → bài toán text riêng
  US:
    timezone: America/New_York
    currency: USD
    locale: en_US
    catalog: amazon
    payment_mix: {credit_card: .55, paypal: .25, debit_card: .20}
    device_mix:  {mobile_web: .45, desktop: .35, mobile_app: .20}
    peaks: [{event: black_friday, x: 5}, {event: cyber_monday, x: 4}]
    conversion_rate: 0.025
  BR: {mode: replay-olist, window: [2017-11-01, 2017-11-30], conversion_rate: 0.022}
  UK: {mode: replay-uci,   window: [2010-11-01, 2010-11-30], conversion_rate: 0.03}
live:
  orders_per_minute: {VN: 6, US: 4}
  max_events_per_sec: 300
  lifecycle_hours: {paid: [0, 2], shipped: [12, 72], delivered: [24, 168]}
  p_cancel: 0.04
  p_return: {VN: 0.03, US: 0.08}
scenarios:            # tỷ lệ chèn lỗi, xem §5
  S-DUP: 0.01
  S-LATE: 0.005
  S-FUTURE: 0.001
  S-BADNAME: 0.001
  S-NOID: 0.0005
  S-UNKPROD: 0.002
  S-BOT: 0.002
  S-DRIFT: {from: "2027-01-05"}   # đặt sau ngày silver chạy ổn với schema v1
  S-ORPHAN: 0.001
```

Generator ghi **manifest** những gì đã chèn vào `landing/generator/manifest/dt=…/run-<id>.json`, để gold so "đã chèn" với "đã bắt" ([04 §6](04-chat-luong-du-lieu.md#6-đối-chiếu-chèn-lỗi--bắt-được)).

### 2.2 Mô hình phiên

```mermaid
flowchart LR
  S[session_start] --> H[page_view]
  H -->|tìm| Q[search]
  H --> L[view_item_list]
  Q --> L
  L --> V[view_item]
  V -->|xem thêm| V
  V --> C[add_to_cart]
  C --> V
  C --> K[begin_checkout]
  K --> P[add_payment_info]
  P --> O[purchase]
  H & Q & L & V & C & K & P -.rời đi.-> X((hết phiên))
```

| Tham số | Lấy từ |
|---|---|
| Giờ trong ngày, thứ, mùa vụ | EDA trên đơn thật (Olist, UCI); VN/US theo `peaks` cấu hình |
| Danh mục/sản phẩm được xem, giá | EDA độ phổ biến (Olist, UCI); số `rating_number` trong Amazon metadata (VN/US) |
| Từ khoá tìm kiếm | Lấy từ tên sản phẩm + biến thể (lỗi gõ, không dấu với tiếng Việt); một phần từ khoá **không có sản phẩm** (`n_results = 0`) |
| Tỷ lệ chuyển đổi từng bước, kênh, thiết bị | Giả định theo số liệu ngành, ghi rõ trên dashboard |

### 2.3 EDA trước khi viết generator

Đặt ở `data_flow/sources/generator/eda/`: phân bố đơn theo giờ/thứ/ngày (thấy Black Friday 2017 ở BR, mùa Giáng sinh 2010 ở UK), độ phổ biến danh mục, giá theo danh mục, số món/đơn, hình thức thanh toán, tỷ lệ khách quay lại, thời gian giao và trễ hạn ↔ điểm review. Kết quả EDA là các file tham số (`params_BR.json`, …) generator đọc vào.

## 3. Topic và message

Mẫu đầy đủ từng loại, quy tắc và công cụ kiểm: [07-hop-dong-generator.md](07-hop-dong-generator.md).

| Topic | Key | Partition | Giữ | Schema |
|---|---|---|---|---|
| `web.ga4.events` | `user_pseudo_id` (giữ thứ tự theo người dùng) | 6 | 72 giờ | [schemas/web.ga4.events.v1.json](schemas/web.ga4.events.v1.json) |
| `shop.oms.order_status` | `order_id` | 3 | 72 giờ | [schemas/shop.oms.order_status.v1.json](schemas/shop.oms.order_status.v1.json) |

### 3.1 `web.ga4.events` — theo bố cục export GA4

```json
{
  "event_id": "5f1c…uuid",
  "event_name": "add_to_cart",
  "event_timestamp": 1796458503120000,
  "event_ts": "2026-12-05T15:15:03.120+07:00",
  "sent_ts": "2026-12-05T08:15:04.010Z",
  "market": "VN",
  "user_pseudo_id": "1907453210.1764900000",
  "user_id": "shop:VN-C-000871",
  "event_params": [
    {"key": "ga_session_id", "value": {"int_value": 1796458200}},
    {"key": "ga_session_number", "value": {"int_value": 3}},
    {"key": "page_location", "value": {"string_value": "https://vn.globalmart.example/p/B07XYZ1234"}},
    {"key": "engagement_time_msec", "value": {"int_value": 5400}}
  ],
  "device": {"category": "mobile", "operating_system": "Android", "language": "vi-vn"},
  "geo": {"country": "VN", "region": "Ha Noi", "city": "Ha Noi"},
  "traffic_source": {"source": "facebook", "medium": "social", "name": "1212_sale"},
  "ecommerce": {"currency": "VND", "value": 459000},
  "items": [
    {"item_id": "B07XYZ1234", "item_name": "Stainless Steel Kettle 1.7L", "item_brand": "Acme",
     "item_category": "Home & Kitchen", "price": 459000, "quantity": 1}
  ],
  "schema_version": 1
}
```

| `event_name` | Trường bắt buộc thêm |
|---|---|
| `session_start`, `page_view` | `event_params.page_location` |
| `login` | `user_id` có giá trị |
| `search` | `event_params.search_term`, `event_params.n_results` (tham số riêng của GlobalMart) |
| `view_item_list` | `event_params.item_list_name`, `items[]` |
| `view_item`, `add_to_cart`, `remove_from_cart` | `items[]` (1 phần tử), `ecommerce.value` |
| `begin_checkout`, `add_payment_info` | `items[]`, `ecommerce.value`; `add_payment_info` có `event_params.payment_type` |
| `purchase` | `ecommerce.transaction_id` (= mã đơn nguồn), `ecommerce.value`, `ecommerce.shipping`, `items[]` |

Ba mốc thời gian: `event_ts` (sự kiện xảy ra, theo đồng hồ của chế độ đang chạy), `sent_ts` (lúc gửi, đồng hồ thật UTC), `sent_sim_ts` (lúc gửi theo đồng hồ mô phỏng, chỉ có ở replay; ở live bỏ trường này, coi như bằng `sent_ts`). Đến trễ: `coalesce(sent_sim_ts, sent_ts) − event_ts` lớn.

### 3.2 `shop.oms.order_status`

`event_id`, `order_id`, `market`, `status`, `previous_status`, `event_ts`, `sent_ts`. Chỉ chế độ live (đơn `shop`); BR/UK đã có mốc thời gian trong bảng đơn.

## 4. Bronze (NiFi `ConsumeKafka` → gom lô → `PutIcebergRecord`)

Đã làm: `data_flow/ingestion/nifi_flows/kafka_stream.py`, vận hành ở [docs/huong-dan/nap-bronze.md](../../docs/huong-dan/nap-bronze.md).

- **`bronze.web__ga4_events`**: cột cấp 1 (`event_id`, `event_name`, `event_ts`, `market`, `user_pseudo_id`, `user_id`, `schema_version`) để lọc; `event_params`, `device`, `geo`, `traffic_source`, `ecommerce`, `items` giữ **dạng chuỗi JSON**; cộng `_raw`, `_kafka_*`, cột kỹ thuật. Trường lạ hay sai kiểu không làm hỏng việc ghi bronze.
- **`bronze.shop__order_status_events`**: trường §3.2 + `_raw`, `_kafka_*`, cột kỹ thuật.
- Mọi cột là chuỗi. Message không phải JSON vẫn vào bronze, chỉ có `_raw` và `_kafka_*` (silver cách ly theo R-EVT-01).

Gộp lô 5 phút để tránh file nhỏ. Offset commit khi NiFi đã lưu message xuống đĩa (khác bản thiết kế đầu: commit sau khi ghi Iceberg; NiFi không hỗ trợ). Lô ghi hỏng nằm ở hàng đợi LỖI của NiFi và nạp lại được; `--kiem` đối chiếu từng offset nên thấy ngay nếu thiếu hay lặp.

## 5. Kịch bản chèn lỗi có kiểm soát

| Mã | Generator làm gì | Downstream bắt bằng | Kỳ vọng |
|---|---|---|---|
| S-DUP | Gửi lại nguyên sự kiện | PR-12 | Silver không trùng; đếm được số bản bỏ |
| S-LATE | Giữ lại, gửi trễ 1–48 giờ | R-EVT-05 | Vào silver, gắn cờ, phiên tính lại |
| S-FUTURE | `event_ts` sau `sent_sim_ts` > 5 phút | R-EVT-06 | Gắn cờ |
| S-BADNAME | `event_name` lạ | R-EVT-03 | Gắn cờ, không tính vào phễu |
| S-NOID | Thiếu `event_id` / `user_pseudo_id` / `ga_session_id` | R-EVT-01 | Cách ly |
| S-UNKPROD | `item_id` không có trong catalog | R-EVT-07 | Gắn cờ |
| S-BOT | Phiên hàng trăm sự kiện trong vài giây | R-SES-01 | `is_bot`, loại khỏi phễu |
| S-DRIFT | Từ ngày cấu hình thêm `items[].coupon`, `schema_version = 2`, đổi `engagement_time_msec` sang chuỗi | R-EVT-09 + schema evolution | Không vỡ pipeline; cột mới xuất hiện ở silver sau khi cập nhật job |
| S-ORPHAN | (live) `purchase` có mã đơn không bao giờ vào `shop` DB | R-EVT-08 | Báo cáo đối soát |

## 6. Silver

### 6.1 `silver.ecom__events` — 1 dòng = 1 sự kiện

| Cột | Kiểu | Xử lý |
|---|---|---|
| `event_id` | string | khoá, PR-12 |
| `market`, `source_system` (`ga4_sim` / `rees46`) | string | |
| `event_name` | string | ngoài danh sách → R-EVT-03 |
| `event_ts` (UTC), `event_date_local` | | |
| `session_id` | string | `user_pseudo_id` + `ga_session_id` |
| `user_pseudo_id`, `customer_key` | string | `customer_key` từ `user_id` |
| `device_category`, `os`, `country`, `region`, `city` | string | từ struct |
| `traffic_source`, `traffic_medium`, `campaign` | string | |
| `page_location`, `search_term`, `n_results`, `payment_type`, `engagement_time_ms` | | **pivot từ `event_params`** (mảng key/value → cột có kiểu) |
| `transaction_order_key` | string | `<source>:<transaction_id>` |
| `value_local`, `value_usd`, `currency` | | quy đổi tỷ giá |
| `n_items` | int | |
| `is_late_arrival`, `pipeline_latency_s` | | |
| `dq_flags`, cột kỹ thuật | | |

### 6.2 `silver.ecom__event_items` — 1 dòng = 1 sản phẩm trong 1 sự kiện

**Explode mảng `items`**: `event_id`, `item_index`, `product_key`, `item_name`, `item_category`, `price_local`, `price_usd`, `quantity`. Dùng cho phễu theo sản phẩm.

### 6.3 `silver.ecom__sessions` — 1 dòng = 1 phiên

`session_id`, `market`, `user_pseudo_id`, `customer_key`, `session_start_ts`, `session_end_ts`, `session_date_local`, `duration_s`, `device_category`, `traffic_source/medium`, `landing_page`, `n_events`, `n_page_views`, `n_searches`, `n_zero_result_searches`, `n_items_viewed`, `n_add_to_cart`, các cờ `reached_view_item`, `reached_add_to_cart`, `reached_checkout`, `reached_payment`, `converted`, `order_key`, `is_bot`, `is_synthetic`, `dq_flags`.

Sessionize bằng window function (theo `ga_session_id`; nếu thiếu thì khoảng nghỉ 30 phút); tính lại các ngày bị chạm trong 3 ngày gần nhất để hứng sự kiện trễ.

### 6.4 `silver.ecom__order_status_history` — 1 dòng = 1 lần đổi trạng thái

Gộp ba nguồn: Kafka `shop.oms.order_status` (live), và **suy ra từ các cột mốc thời gian** của Olist (`approved_at`, `delivered_carrier_date`, …). UCI chỉ có một mốc. Khoá (`order_key`, `status`, `status_ts`). Dùng tính "đơn nằm ở mỗi trạng thái bao lâu".

## 7. Tuỳ chọn: phát lại REES46 (P3)

REES46 là log hành vi **thật** của một cửa hàng đa ngành (`view` / `cart` / `remove_from_cart` / `purchase`, có `category_code`, `brand`, `price`, `user_session`). Dùng để:
- **thử tải**: phát lại vài chục triệu sự kiện vào Kafka với tốc độ cao, đo NiFi/Iceberg/Spark;
- **so phân bố** hành vi sinh ra với hành vi thật (thời gian phiên, tỷ lệ xem → giỏ).

Đi qua bronze riêng `bronze.rees46__events`, silver ánh xạ vào cùng `ecom__events` với `source_system = 'rees46'`, `market = 'EXT'` (không trộn vào báo cáo thị trường).

## 8. Đối soát

| Kiểm | Kỳ vọng |
|---|---|
| Mỗi `purchase` (trừ S-ORPHAN) có `transaction_order_key` trong `silver.ecom__orders` sau ≤ 2 chu kỳ nạp | 100 % |
| Mỗi đơn replay trong cửa sổ có đúng 1 phiên `converted` | 100 % |
| Trạng thái cuối trong `order_status_history` = `ecom__orders.status` (shop) | lệch → R-OSE-02 |

## 9. Khối lượng ước tính

| Phạm vi | Phiên | Sự kiện (~10/phiên) | Bronze |
|---|---|---|---|
| Replay BR 11/2017 (~7.500 đơn, 2,2 %) | ~340 nghìn | ~3,4 triệu | < 1 GB |
| Replay UK 11/2010 (~2.700 hoá đơn, 3 %) | ~90 nghìn | ~0,9 triệu | < 0,3 GB |
| Live VN + US, 10 đơn/phút | ~500 phiên/phút | ~80–100 sự kiện/giây | ~2–3 GB/ngày chạy liên tục |
| REES46 thử tải | | hàng chục triệu | vài GB |

Chạy live liên tục cần DAG bảo trì Iceberg (compaction, expire snapshot), đã có `infra__iceberg__bao_tri`.
