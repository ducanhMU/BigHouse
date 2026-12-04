# 02 — Luồng streaming: hành vi người dùng và trạng thái đơn

## 1. Vì sao cần luồng này

Olist chỉ có những gì **đã thành đơn**: không có lượt xem, tìm kiếm, giỏ hàng, và không có người xem mà không mua. Muốn phân tích phễu chuyển đổi và hành vi, ta **sinh dữ liệu có kiểm soát**: phân bố lấy từ EDA trên Olist, khoá lấy từ danh mục Olist, và lỗi được chèn có chủ đích để kiểm tra downstream có bắt được hay không.

Câu hỏi luồng này trả lời (kết hợp với luồng 1):
- Tỷ lệ chuyển đổi xem → giỏ → thanh toán → mua, theo ngày, kênh, thiết bị, bang.
- Danh mục/sản phẩm được xem nhiều nhưng ít mua.
- Hành vi trước khi mua: số phiên, thời gian cân nhắc, tìm kiếm gì.
- Khách quay lại: người đã mua có quay lại xem/mua tiếp không.

## 2. Generator — "ứng dụng sàn" giả lập

Một service Python ở `data_flow/sources/generator/` (service `src-generator`, profile `sources`). Nó đóng vai ứng dụng sàn nên ghi ra **ba nơi** như một hệ thống thật:

| Đầu ra | Nội dung | Luồng nhận |
|---|---|---|
| Kafka `web.tracking.events` | Sự kiện hành vi (clickstream) | 2 |
| Kafka `oms.ecom.order_status` | Đơn đổi trạng thái | 2 |
| `src-olist-db` schema `olist` | Đơn, dòng hàng, thanh toán, review **mới** (chế độ live) | 1 (INCREMENTAL) |
| Bucket `landing/support/emails/` | Email khiếu nại của khách (chế độ live) | 3 |

### 2.1 Hai chế độ

| | **replay** (P1) | **live** (P2) |
|---|---|---|
| Đồng hồ mô phỏng | Chạy trong khoảng lịch sử Olist (ví dụ 01–30/11/2017) | Bắt đầu sau ngày cuối của Olist (01/09/2018), chạy nhanh `speed` lần (60 = 1 phút thật là 1 giờ mô phỏng) |
| Phiên có mua | Dựng **quanh đơn thật** của Olist: kết thúc bằng `purchase` mang đúng `order_id`, sản phẩm, hình thức thanh toán, `customer_unique_id` | Tạo đơn mới `syn…`, **ghi vào DB** rồi phát `purchase` |
| Phiên không mua | Sinh thêm theo tỷ lệ chuyển đổi | Như replay |
| Trạng thái đơn | Phát lại từ các mốc có sẵn (`approved_at`, `delivered_carrier_date`…) | Generator tự tiến trạng thái theo thời gian (có đơn trễ, đơn huỷ), cập nhật DB + phát sự kiện |
| Review, email | Không sinh (đã có review thật) | Sau khi giao: sinh review (điểm phụ thuộc giao trễ hay không); một phần đơn trễ/điểm thấp sinh email khiếu nại |
| Dùng để | Phân tích phễu trên lịch sử thật, demo | Chứng minh hệ thống chạy liên tục: INCREMENTAL, MERGE, streaming, tài liệu cùng lúc |

Nhờ "dựng quanh đơn thật", mọi sự kiện `purchase` của replay join được với `silver.ecom__orders`. Nhờ "ghi vào DB", đơn của live đi qua cả luồng 1 lẫn luồng 2.

### 2.2 Cấu hình (gợi ý)

```yaml
# data_flow/sources/generator/config.yaml
seed: 42
mode: replay                    # replay | live
replay:
  window: [2017-11-01, 2017-11-30]
live:
  sim_start: 2018-09-01T00:00:00-03:00
  speed: 60                     # 1 phút thật = 1 giờ mô phỏng
  max_events_per_sec: 200
funnel:                         # giả định, xem §3; chỉnh sau EDA
  conversion_rate: 0.025        # phiên có mua / tổng phiên
  login_rate_returning: 0.6
  p_search: 0.45
  p_add_to_cart_after_view: 0.09
  p_checkout_after_cart: 0.55
  p_purchase_after_checkout: 0.65
  session_timeout_min: 30
mix:
  channel: {organic_search: .35, direct: .2, paid_search: .15, social: .15, email: .1, referral: .05}
  device:  {mobile_app: .35, mobile_web: .35, desktop: .30}
scenarios:                      # tỷ lệ chèn lỗi, xem §5
  S-DUP: 0.01
  S-LATE: 0.005
  S-FUTURE: 0.001
  S-BADTYPE: 0.001
  S-NOID: 0.0005
  S-UNKPROD: 0.002
  S-BOT: 0.002
  S-DRIFT: {from: 2017-11-20}
```

Generator **ghi lại chính xác những gì đã chèn** vào `landing/generator/manifest/dt=…/run-<id>.json` (bao nhiêu sự kiện mỗi kịch bản, `event_id` nào). Gold dùng file này để so "đã chèn" với "đã bắt được" ([04 §6](04-chat-luong-du-lieu.md#6-đối-chiếu-chèn-lỗi--bắt-được)).

## 3. Mô hình phiên

Mỗi phiên là một chuỗi bước. Sau mỗi bước, người dùng đi tiếp hoặc rời đi:

```mermaid
flowchart LR
  S[session_start] --> H[page_view home/category]
  H -->|p_search| Q[search]
  H --> V[product_view]
  Q --> V
  V -->|xem thêm| V
  V -->|p_add_to_cart| C[add_to_cart]
  C -->|xem thêm| V
  C -->|p_checkout| K[begin_checkout]
  K --> P[add_payment_info]
  P -->|p_purchase| O[purchase]
  H & Q & V & C & K & P -.rời đi.-> X((hết phiên))
```

| Tham số | Lấy từ | Ghi chú |
|---|---|---|
| Giờ trong ngày, thứ trong tuần, mùa vụ của phiên | **EDA Olist**: phân bố `order_purchase_timestamp` | Phiên không mua theo cùng đường cong, lệch sớm hơn một chút |
| Danh mục / sản phẩm được xem | **EDA**: độ phổ biến danh mục trong `order_items` | Thêm nhiễu để có sản phẩm "xem nhiều mua ít" |
| Giá trong `product_view` | **EDA**: giá thật của sản phẩm trong `order_items` (trung vị) | |
| Số món trong giỏ, hình thức thanh toán | **EDA**: `order_items`, `order_payments` | Phiên có mua dùng đúng dữ liệu đơn |
| Bang của khách | **EDA**: `customers.customer_state` | Khách mới sinh theo phân bố này |
| Tỷ lệ chuyển đổi từng bước, kênh, thiết bị | **Giả định** (số liệu ngành TMĐT phổ biến) | Ghi rõ là giả định trên dashboard |

## 4. EDA cần làm trước khi viết generator

Notebook/SQL đặt ở `data_flow/sources/generator/eda/`, chạy trên `silver.ecom__*` (hoặc trực tiếp `src-olist-db`):

1. Số đơn theo giờ × thứ, theo ngày (thấy đỉnh Black Friday 24/11/2017, trên 1.000 đơn/ngày).
2. Độ phổ biến danh mục, phân bố giá theo danh mục.
3. Số món/đơn, số người bán/đơn, hình thức thanh toán, số kỳ trả góp.
4. Phân bố bang của khách và người bán; khoảng cách giao hàng.
5. Thời gian giao, tỷ lệ trễ hạn theo bang; quan hệ trễ hạn ↔ điểm review (để live sinh review hợp lý).
6. Tỷ lệ khách quay lại (`customer_unique_id` có trên 1 đơn, khoảng 3%), dùng cho `login_rate_returning`.

**Mở rộng phạm vi so với Olist** (đã quyết định có chủ đích, ghi trong dashboard): thêm chiều **kênh** và **thiết bị**, thêm **người xem không mua**, thêm **khách vãng lai** (`anonymous_id`). Không mở rộng sang quốc gia khác để không phá khoá `zip_code_prefix`/bang.

## 5. Kịch bản kiểm soát (chèn lỗi có chủ đích)

| Mã | Generator làm gì | Downstream phải bắt bằng | Kỳ vọng |
|---|---|---|---|
| S-DUP | Gửi lại nguyên sự kiện (cùng `event_id`) | PR-12 khử trùng | Silver không trùng; đếm được số bản bị bỏ |
| S-LATE | Giữ sự kiện lại, gửi trễ 1–48 giờ (đồng hồ mô phỏng) so với `event_ts` | R-EVT-05 | Vẫn vào silver, gắn cờ; phiên được tính lại |
| S-FUTURE | `event_ts` sau `sent_sim_ts` hơn 5 phút (lệch đồng hồ thiết bị) | R-EVT-06 | Gắn cờ |
| S-BADTYPE | `event_type` không có trong danh sách | R-EVT-03 | Gắn cờ, không tính vào phễu |
| S-NOID | Thiếu `event_id` hoặc `session_id` | R-EVT-01 | Vào `ecom__rejected` |
| S-UNKPROD | `product_id` không có trong danh mục | R-EVT-07 | Gắn cờ |
| S-BOT | Phiên hàng trăm sự kiện trong vài giây | R-SES-01 | `is_bot = true`, loại khỏi phễu |
| S-DRIFT | Từ ngày cấu hình, thêm trường mới `properties.coupon_code`, `schema_version = 2` | Bronze giữ trong `_raw`; silver bỏ qua trường lạ | Không vỡ pipeline |
| S-ORPHAN | (live) `purchase` có `order_id` không bao giờ vào DB | R-EVT-08 | Báo cáo đối soát |

## 6. Topic và message

Hợp đồng đầy đủ dạng JSON Schema: [schemas/web.tracking.events.v1.json](schemas/web.tracking.events.v1.json), [schemas/oms.ecom.order_status.v1.json](schemas/oms.ecom.order_status.v1.json). Khai báo vào `data_flow/ingestion/kafka_topics.yaml` khi chốt.

| Topic | Key | Partition | Giữ | Nội dung |
|---|---|---|---|---|
| `web.tracking.events` | `session_id` (giữ thứ tự trong phiên) | 3 | 72 giờ | Sự kiện hành vi |
| `oms.ecom.order_status` | `order_id` | 3 | 72 giờ | Đơn đổi trạng thái |

### 6.1 `web.tracking.events` — cấu trúc chung (envelope)

```json
{
  "event_id": "5f1c…-uuid",
  "event_type": "product_view",
  "schema_version": 1,
  "event_ts": "2017-11-24T21:15:03.120-02:00",
  "sent_ts": "2026-12-05T08:00:01.004Z",
  "sent_sim_ts": "2017-11-24T21:15:04.010-02:00",
  "session_id": "uuid",
  "anonymous_id": "uuid",
  "customer_unique_id": null,
  "device": "mobile_app",
  "channel": "paid_search",
  "geo_state": "SP",
  "page": {"type": "product", "url": "/p/4244733e06e7ecb4970a6e2683c13e61"},
  "properties": {"product_id": "4244733e…", "category": "cama_mesa_banho", "price": 89.90}
}
```

| `event_type` | Bắt buộc trong `properties` |
|---|---|
| `session_start` | `landing_page`, `referrer` (có thể null) |
| `page_view` | — (dùng `page`) |
| `login` | — (`customer_unique_id` có giá trị từ sự kiện này) |
| `search` | `query`, `n_results` |
| `product_view` | `product_id`, `category`, `price` |
| `add_to_cart` / `remove_from_cart` | `product_id`, `quantity`, `price` |
| `begin_checkout` | `cart_value`, `n_items` |
| `add_payment_info` | `payment_type` |
| `purchase` | `order_id`, `order_value`, `n_items`, `payment_type` |

Ba mốc thời gian: `event_ts` (sự kiện xảy ra, đồng hồ mô phỏng), `sent_sim_ts` (lúc gửi, đồng hồ mô phỏng — so với `event_ts` để biết đến trễ), `sent_ts` (lúc gửi, đồng hồ thật UTC — đo độ trễ pipeline).

Không có sự kiện "kết thúc phiên": phiên kết thúc khi không có sự kiện trong 30 phút (silver tự tính).

### 6.2 `oms.ecom.order_status`

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `event_id` | string (uuid) | |
| `order_id`, `customer_id` | string | |
| `status` | string | Trạng thái mới (8 giá trị của orders) |
| `previous_status` | string, null | |
| `event_ts` | ISO-8601 có offset | Lúc đổi trạng thái (đồng hồ mô phỏng) |
| `sent_ts` | ISO-8601 UTC | |
| `sent_sim_ts` | ISO-8601 có offset | Lúc gửi theo đồng hồ mô phỏng |
| `origin` | `replay` / `live` | |

## 7. Bronze (duc_anh, NiFi `ConsumeKafkaRecord` → `PutIcebergRecord`)

Offset chỉ commit sau khi ghi Iceberg thành công; gộp lô 1–5 phút (`MergeRecord`) để không tạo quá nhiều file nhỏ.

**`bronze.web__events`**: các trường envelope thành cột (`string`, giữ nguyên định dạng thời gian), `page` và `properties` để dạng **chuỗi JSON**, cộng `_raw` và các cột `_kafka_*`, `_ingest_ts`… Lý do: trường lạ (S-DRIFT) hay sai kiểu không làm hỏng việc ghi bronze; silver mới ép kiểu.

**`bronze.oms__order_status`**: trường theo §6.2 + cột kỹ thuật.

## 8. Silver

### 8.1 `silver.ecom__events` — 1 dòng = 1 sự kiện (đã khử trùng)

| Cột | Kiểu | Xử lý |
|---|---|---|
| `event_id` | string | khoá; PR-12 |
| `event_type` | string | `lower`; ngoài danh sách → R-EVT-03 |
| `event_ts` | timestamp | đổi về giờ Brazil ([00 §4](00-quy-uoc-chung.md#4-thời-gian)) |
| `event_date` | date | partition |
| `sent_ts` | timestamptz | |
| `sent_sim_ts` | timestamp | đổi về giờ Brazil |
| `session_id`, `anonymous_id`, `customer_unique_id` | string | |
| `device`, `channel`, `geo_state` | string | |
| `page_type` | string | từ `page.type` |
| `product_id`, `category`, `price`, `quantity`, `search_query`, `order_id`, `order_value`, `payment_type`, `cart_value`, `n_items` | theo loại | tách từ `properties`, ép kiểu; tiền `decimal(12,2)` |
| `schema_version` | int | |
| `is_late_arrival` | boolean | R-EVT-05 |
| `pipeline_latency_s` | double | `_ingest_ts − sent_ts` |
| `dq_flags` + cột kỹ thuật | | |

Ghi: `MERGE` theo `event_id`, chỉ đụng các partition `event_date` có dữ liệu mới.

### 8.2 `silver.ecom__sessions` — 1 dòng = 1 phiên

| Cột | Kiểu | Cách tính |
|---|---|---|
| `session_id` | string | khoá |
| `anonymous_id`, `customer_unique_id` | string | `customer_unique_id` = giá trị khác null đầu tiên trong phiên |
| `session_start_ts`, `session_end_ts`, `session_date` | | min/max `event_ts` |
| `duration_s` | double | |
| `device`, `channel`, `geo_state`, `landing_page_type` | string | từ `session_start` |
| `n_events`, `n_page_views`, `n_searches`, `n_product_views`, `n_add_to_cart` | int | |
| `reached_product_view`, `reached_add_to_cart`, `reached_checkout`, `reached_payment`, `converted` | boolean | các bước phễu |
| `order_id` | string | từ `purchase` |
| `is_bot` | boolean | R-SES-01 |
| `is_synthetic` | boolean | luôn `true` (toàn bộ hành vi là sinh) |
| `dq_flags` | array | gộp cờ của các sự kiện trong phiên |

Ghi: tính lại cho các `session_date` bị chạm trong 3 ngày gần nhất (để hứng sự kiện trễ), overwrite partition.

### 8.3 `silver.ecom__order_status_history` — 1 dòng = 1 lần đổi trạng thái

`order_id`, `status`, `previous_status`, `status_ts`, `origin`, `dq_flags` + cột kỹ thuật. Khoá: (`order_id`, `status`, `status_ts`). Rule R-OSE-01, R-OSE-02.

Đây là lịch sử mà luồng batch không có (bảng `orders` chỉ giữ trạng thái cuối), dùng để tính "đơn nằm ở mỗi trạng thái bao lâu".

## 9. Đối soát giữa luồng 1 và luồng 2

| Kiểm | Kỳ vọng |
|---|---|
| Mỗi `purchase` (không dính S-ORPHAN) có `order_id` trong `silver.ecom__orders` sau tối đa 2 chu kỳ nạp batch | 100 % |
| Mỗi đơn replay trong cửa sổ có đúng một phiên `converted` | 100 % |
| Trạng thái cuối trong `order_status_history` = `silver.ecom__orders.status` | lệch → R-OSE-02 |

## 10. Khối lượng ước tính

| Phạm vi | Đơn | Phiên (2,5 % chuyển đổi) | Sự kiện (~8/phiên) | Bronze Parquet |
|---|---|---|---|---|
| 1 tháng (11/2017) | ≈ 7.500 | ≈ 300 nghìn | ≈ 2,5 triệu | < 0,5 GB |
| Toàn bộ 2017–2018 | ≈ 99 nghìn | ≈ 4 triệu | ≈ 30–40 triệu | vài GB |
| Live, `speed` 60 | vài đơn/phút | | ≈ 50–200 sự kiện/giây | ≈ 1–2 GB/ngày chạy liên tục |

Chạy live liên tục thì cần job bảo trì Iceberg (compaction, expire snapshot) mà DAG `infra__iceberg__bao_tri` đã có.
