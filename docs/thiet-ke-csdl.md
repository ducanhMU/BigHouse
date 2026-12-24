# Thiết kế cơ sở dữ liệu Lakehouse GlobalMart

> Tài liệu "như đang chạy" (as-built), chốt 24/12/2026. Kiểu dữ liệu, phân vùng và số dòng lấy thẳng từ Trino trên server.
> Hệ thống chạy thế nào: [thiet-ke-he-thong.md](thiet-ke-he-thong.md). Quy ước gốc: [data_design/00](../data_flow/data_design/00-quy-uoc-chung.md).

**Mục lục**
1. [Nơi lưu dữ liệu](#1-nơi-lưu-dữ-liệu)
2. [Quy ước chung](#2-quy-ước-chung)
3. [Mô hình thực thể (silver)](#3-mô-hình-thực-thể-silver)
4. [Bronze](#4-bronze)
5. [Silver](#5-silver)
6. [Gold](#6-gold)
7. [Cơ sở dữ liệu vận hành (PostgreSQL)](#7-cơ-sở-dữ-liệu-vận-hành-postgresql)
8. [Phụ lục: từ điển cột](#8-phụ-lục-từ-điển-cột)

---

## 1. Nơi lưu dữ liệu

```mermaid
flowchart TB
  subgraph S3["Object storage S3 (Silo)"]
    L["landing/<br/>file nguồn: ecb, uci_retail, amazon,<br/>bitext, support, generator"]
    W["warehouse/<br/>file Parquet + metadata Iceberg<br/>models/ (mô hình ML)"]
    BK["backup/"]
  end
  LK["Lakekeeper (Iceberg REST catalog)<br/>warehouse 'lakehouse'"] --> W
  LK --> PGM[("Postgres DB lakekeeper<br/>metadata catalog")]
  T["Trino: catalog 'iceberg'"] --> LK
  SP["Spark: catalog 'iceberg'"] --> LK
  subgraph NS["3 namespace"]
    B[bronze] --- SV[silver] --- G[gold]
  end
  LK --- NS
```

| Lớp | Công nghệ | Định dạng | Ghi bởi | Đọc bởi |
|---|---|---|---|---|
| Bronze | Iceberg v2 | Parquet | NiFi (`PutIceberg`) | Spark silver, generator (chỉ đọc) |
| Silver | Iceberg v2 | Parquet (một số bảng ZSTD) | Spark (MERGE) | dbt/Trino, Spark ML |
| Gold | Iceberg v2 | Parquet | dbt trên Trino; Spark ML cho bảng mô hình | Superset, chatbot, OpenMetadata |
| Vận hành | PostgreSQL 17 | — | các service | — |

Truy vấn từ Trino luôn ghi đầy đủ `iceberg.<namespace>.<bảng>`, ví dụ `select * from iceberg.gold.sales__daily`. Superset dùng sẵn catalog `iceberg`, nên viết `gold.sales__daily` là đủ.

**Quy mô (24/12/2026):** 25 bảng bronze (~46 triệu dòng, phần lớn do Olist được nạp FULL nhiều lần), 27 bảng silver (~29 triệu), 36 bảng gold (~17 triệu).

## 2. Quy ước chung

### 2.1 Tên

| Đối tượng | Mẫu | Ví dụ |
|---|---|---|
| Bảng bronze | `bronze.<nguồn>__<bảng nguồn>` | `bronze.olist__orders`, `bronze.web__ga4_events` |
| Bảng silver | `silver.ecom__<thực thể>` (không theo nguồn) | `silver.ecom__orders` chứa đơn của cả 4 thị trường |
| Bảng tham chiếu | `silver.ref__<tên>` (nạp từ seed dbt) | `silver.ref__vn_provinces` |
| Bảng gold | `gold.<chủ đề>__<bảng>` | `gold.sales__daily`, `gold.cx__review_sentiment` |
| Cột | `snake_case`; thời điểm `_ts`, ngày `_date`, cờ `is_`/`has_`, đếm `n_`, tiền `_local`/`_usd` | `purchase_date_local`, `order_value_usd` |
| Cột kỹ thuật | tiền tố `_` | `_ingest_ts`, `_batch_id`, `_silver_ts`, `_gold_ts` |

### 2.2 Thị trường và nguồn

| `market` | `source_system` | Tiền | Múi giờ |
|---|---|---|---|
| `BR` | `olist` | BRL | America/Sao_Paulo |
| `UK` | `uci_retail` | GBP | Europe/London |
| `VN` | `shop` | VND | Asia/Ho_Chi_Minh |
| `US` | `shop` | USD | America/New_York |

Review Amazon thuộc `source_system = 'amazon'`; sản phẩm `shop` dùng mã ASIN của Amazon (`amazon:B0…`).

### 2.3 Khoá

Mọi khoá silver/gold có **tiền tố nguồn**, vì hai nguồn có thể trùng mã:

| Khoá | Dạng | Ví dụ |
|---|---|---|
| `order_key` | `<source_system>:<mã đơn>` | `olist:e481f5…`, `uci_retail:536365`, `shop:VN-2026-000123` |
| `customer_key` | `<source_system>:<mã khách>` | Olist dùng `customer_unique_id` (người mua thật) |
| `product_key` | `<nguồn>:<mã sản phẩm>` | `uci_retail:85123A`, `amazon:B07XYZ1234` |
| `seller_key`, `review_key`, `ticket_key`, `return_key`, `session_id`, `event_id` | tương tự | |

Silver giữ thêm mã gốc (`source_order_id`, `source_customer_id`…) để truy ngược. Iceberg không cưỡng chế khoá chính: tính duy nhất do MERGE theo khoá ở job Spark bảo đảm và được test dbt kiểm lại.

### 2.4 Thời gian và tiền

- Thời điểm nghiệp vụ: `timestamp(6) with time zone`, lưu **UTC**.
- Ngày nghiệp vụ: `date` theo **giờ địa phương của thị trường** (`purchase_date_local`, `event_date_local`): báo cáo "theo ngày" đúng ngày của khách nước đó.
- Tiền: `decimal(14,2)`, có cả `*_local` và `*_usd`. Tỷ giá dùng trên dòng lưu ở `fx_rate_to_usd decimal(18,12)` (as-of: ngày gần nhất ≤ ngày giao dịch), lấy từ `silver.ecom__fx_rates`.

### 2.5 Cột kỹ thuật

| Tầng | Cột |
|---|---|
| Bronze | `_ingest_ts`, `_source`, `_batch_id`; thêm `_op`, `_op_ts` (DB), `_kafka_topic/partition/offset/ts`, `_raw` (Kafka), `_file_path`, `_file_size`, `_file_modified_ts` (file) |
| Silver | giữ `_ingest_ts`, `_source`, `_batch_id` của dòng bronze được chọn; thêm `market`, `source_system`, `is_synthetic`, `dq_flags array(varchar)`, `_silver_ts` |
| Gold | `_gold_ts` (một số model incremental có thêm `_src_ts`) |

`dq_flags` chứa mã luật chất lượng (P2 đã sửa, P3 cảnh báo) gắn lên dòng, ví dụ `['R-ALL-08']` (không có tỷ giá). Danh sách luật: [data_design/04](../data_flow/data_design/04-chat-luong-du-lieu.md).

### 2.6 Cách ghi và phân vùng

| Tầng | Loại bảng | Cách ghi | Phân vùng |
|---|---|---|---|
| Bronze | FULL (Olist, danh mục) | Thay bằng lô mới | `day(_ingest_ts)` |
| Bronze | INCREMENTAL (shop), Kafka, file | Append | `day(_ingest_ts)` |
| Silver | Thực thể, giao dịch | `MERGE` theo khoá (§5) | `market` |
| Silver | Sự kiện | `MERGE` theo `event_id` | `market`, `day(event_ts)` |
| Silver | Lịch sử trạng thái, cách ly | `MERGE` / thay theo bảng nguồn | `source_system` |
| Gold | Tổng hợp | dbt `table` (dựng lại); `incremental` merge cho 2 bảng review lớn | không phân vùng |

Bảo trì hằng ngày 02:00 UTC: gộp file nhỏ, xoá snapshot cũ hơn 7 ngày (giữ ít nhất 10), xoá file mồ côi. Vì vậy chỉ quay lại (time travel) được phiên bản bảng trong 7 ngày gần nhất.

## 3. Mô hình thực thể (silver)

```mermaid
erDiagram
  ecom__markets ||--o{ ecom__orders : market
  ecom__customers ||--o{ ecom__orders : customer_key
  ecom__orders ||--|{ ecom__order_items : order_key
  ecom__orders ||--o{ ecom__payments : order_key
  ecom__orders ||--o{ ecom__order_status_history : order_key
  ecom__orders ||--o{ ecom__returns : order_key
  ecom__orders ||--o{ ecom__reviews : order_key
  ecom__orders ||--o{ ecom__support_tickets : order_key
  ecom__products ||--o{ ecom__order_items : product_key
  ecom__sellers ||--o{ ecom__order_items : seller_key
  ecom__products ||--o{ ecom__reviews : product_key
  ecom__category_map ||--o{ ecom__products : "source_category -> category_l1/l2"
  ecom__fx_rates ||--o{ ecom__orders : "currency, ngày (as-of)"
  ecom__customers ||--o{ ecom__sessions : customer_key
  ecom__sessions ||--|{ ecom__events : session_id
  ecom__events ||--o{ ecom__event_items : event_id
  ecom__sessions |o--o| ecom__orders : "order_key (phiên mua)"
  ecom__events |o--o| ecom__orders : transaction_order_key
  ecom__support_kb ||--o{ ecom__support_tickets : "intent"
  ecom__generator_runs ||--o{ ecom__generator_injected : run_id
```

Đọc nhanh:
- **Đơn hàng** là trung tâm: 1 đơn có nhiều dòng hàng, nhiều thanh toán, nhiều mốc trạng thái, có thể có trả hàng, review, ticket.
- **Clickstream**: khách (có thể ẩn danh qua `user_pseudo_id`) → phiên → sự kiện → món trong sự kiện. Phiên mua trỏ tới đơn qua `order_key`.
- **Review** có 2 loại: gắn đơn (Olist, shop) và không gắn đơn (Amazon, `market = 'EXT'`, chỉ gắn sản phẩm).
- Mọi bảng giao dịch tra tỷ giá từ `ecom__fx_rates` theo (tiền tệ, ngày).

## 4. Bronze

Một bảng cho mỗi bảng/luồng nguồn, **mọi cột dữ liệu là `varchar`** giữ nguyên văn nguồn (tên cột viết thường, ký tự lạ thành `_`). Mảng/dict JSON để nguyên chuỗi. Ép kiểu, làm sạch đều ở silver.

| Bảng | Nguồn | Cách nạp | Số dòng* | Ghi chú |
|---|---|---|---:|---|
| `olist__orders`, `__order_items`, `__order_payments`, `__order_reviews`, `__customers`, `__sellers`, `__products`, `__geolocation`, `__product_category_name_translation` | `src-olist-db` | FULL hằng ngày | 2,1 tr / 2,4 tr / 1,8 tr / 1,7 tr / 1,7 tr / 53 k / 560 k / 17 tr / 1,2 k | Mỗi lần nạp là một lô `_batch_id`; silver đọc lô mới nhất |
| `shop__orders`, `__order_lines`, `__customers`, `__products`, `__returns`, `__reviews` | `src-shop-db` | INCREMENTAL theo `updated_at`, mỗi giờ | 13,6 k / 12,9 k / 4,5 k / 6 k / 52 / 72 | Một đơn đổi trạng thái = thêm một dòng |
| `shop__order_status_events` | Kafka `shop.oms.order_status` | Lô 5 phút | 21,6 k | |
| `web__ga4_events` | Kafka `web.ga4.events` | Lô 5 phút | 5,5 tr | `event_params`, `items` là chuỗi JSON; `_raw` nguyên message |
| `uci_retail__invoices` | file CSV theo tháng | Append | 1,07 tr | 25 file |
| `amazon__item_metadata`, `amazon__reviews` | file JSONL | Append | 248 k / 4,63 tr | `timestamp` review là epoch mili giây |
| `bitext__corpus` | file CSV | Append | 26,9 k | câu hỏi CSKH + intent |
| `ecb__fx_daily` | file ECB | Append | 222 k | đã xoay dọc: 1 EUR = `rate_per_eur` × tiền |
| `support__tickets` | file của generator | Append | 1,1 k | |
| `generator__manifest` | file của generator | Append | 78 | lỗi đã chèn, nhãn thật |

\* Số dòng theo metadata Iceberg (gồm mọi lô đã nạp), làm tròn.

## 5. Silver

| Bảng | Một dòng là | Khoá MERGE | Phân vùng | Ghi bởi | Số dòng |
|---|---|---|---|---|---:|
| `ecom__orders` | 1 đơn | `order_key` | market | olist, uci, shop | 152.872 |
| `ecom__order_items` | 1 dòng hàng | `order_key, line_no` | market | olist, uci, shop | 1.119.947 |
| `ecom__payments` | 1 lần thanh toán | `order_key, payment_seq` | market | olist, shop | 328.600 |
| `ecom__order_status_history` | 1 mốc trạng thái | `order_key, status, status_ts` | source_system | olist (suy ra), shop | 505.529 |
| `ecom__returns` | 1 dòng trả hàng | `return_key` | market | uci (hoá đơn huỷ), shop | 17.207 |
| `ecom__customers` | 1 khách | `customer_key` | market | olist, uci, shop | 115.312 |
| `ecom__sellers` | 1 người bán | `seller_key` | market | olist, shop | 7.426 |
| `ecom__products` | 1 sản phẩm | `product_key` | market | olist, uci, amazon | 285.738 |
| `ecom__category_map` | 1 danh mục gốc | `source_system, source_category` | market | olist, uci, amazon | 117 |
| `ecom__geolocation` | 1 mã bưu chính | `zip_code_prefix` | market | olist | 19.015 |
| `ecom__reviews` | 1 review | `review_key` | market | olist, amazon, shop; ML ghi `sentiment_*` | 4.675.362 |
| `ecom__events` | 1 sự kiện web | `event_id` | market, day(event_ts) | events | 5.326.883 |
| `ecom__event_items` | 1 món trong sự kiện | `event_id, item_index` | market, day(event_ts) | events | 10.051.473 |
| `ecom__event_receipts` | 1 message Kafka đã nhận | `kafka_topic, partition, offset` | market | events (khử trùng) | 5.402.619 |
| `ecom__sessions` | 1 phiên | `session_id` | market | events (tính lại 3 ngày) | 871.423 |
| `ecom__support_tickets` | 1 ticket | `ticket_key` | market | support; ML ghi `intent_*`, `sentiment_*` | 1.054 |
| `ecom__support_kb` | 1 intent mẫu | `kb_key` | intent_group | support (Bitext) | 24.635 |
| `ecom__fx_rates` | tiền × ngày | `rate_date, currency` | currency | ref | 394.115 |
| `ecom__markets` | 1 thị trường | `market` | — | seed | 4 |
| `ecom__generator_runs`, `_injected`, `_ticket_labels` | lượt sinh / lỗi chèn / nhãn ticket | — | — | support (manifest) | 78 / 521 / 987 |
| `ecom__rejected` | 1 dòng bị chặn | `source_table, record_key` | source_system | mọi job | 2.647 |
| `ref__amazon_category_l1`, `ref__vn_provinces`, `ref__vnd_usd_monthly` | tham chiếu | — | — | seed dbt | 34 / 34 / 24 |
| `_checkpoint` | lô bronze đã xử lý của mỗi job | `job, source_table` | — | mọi job | — |

Những cột cần biết:

| Bảng | Cột | Ý nghĩa |
|---|---|---|
| `ecom__orders` | `status` | trạng thái chung: `placed`, `paid`, `shipped`, `delivered`, `canceled`, `returned`; `source_status` là trạng thái gốc |
| | `is_valid_sale` | đơn tính doanh thu (không huỷ, không lỗi chặn) |
| | `is_late`, `delay_days`, `delivery_days` | giao trễ so với ngày hẹn |
| | `has_timestamp_issue` | thứ tự thời điểm bất thường (vd giao trước khi mua) |
| `ecom__products` | `category_l1`, `category_l2`, `mapping_method` | danh mục chung; `manual` / `keyword` / `model` |
| `ecom__reviews` | `sentiment_label`, `sentiment_score` (−1…1), `sentiment_model` | do M1 hoặc `lexicon-pt-v1` ghi |
| | `is_rating_text_mismatch` | sao cao mà chê, hoặc sao thấp mà khen |
| `ecom__sessions` | `reached_*`, `converted`, `order_key` | các bước phễu đã đạt; phiên có mua |
| | `is_bot` | phiên bot, bị loại khỏi phễu |
| `ecom__events` | `search_term_norm`, `n_results` | từ khoá đã chuẩn hoá, số kết quả (0 = không tìm thấy) |
| | `is_late_arrival`, `pipeline_latency_s` | sự kiện đến trễ, độ trễ đường ống |
| `ecom__support_tickets` | `intent_pred`, `intent_confidence`, `intent_group`, `urgency` | do M2 ghi; `urgency` từ luật |

## 6. Gold

36 bảng trong một schema `gold`, tiền tố theo chủ đề. Bảng do dbt tạo nằm ở `data_flow/lakehouse/dbt/models/<chủ đề>/`; bảng do Spark ML tạo ghi rõ ở cột "Tạo bởi".

### 6.1 Bán hàng `sales__`

| Bảng | Một dòng là | Nội dung | Số dòng |
|---|---|---|---:|
| `sales__orders_wide` | 1 đơn | Bảng trung tâm: đơn + khách + giá trị local/USD + thanh toán chính + giao hàng + điểm review + phiên mua + ticket/trả hàng | 152.872 |
| `sales__daily` | thị trường × ngày | số đơn hợp lệ, doanh thu USD, AOV, số khách, % khách mới | 1.222 |
| `sales__category_monthly` | thị trường × danh mục × tháng | doanh thu, số đơn, số đơn vị, giá TB, tỷ lệ trả | 1.617 |
| `sales__product_monthly` | sản phẩm × tháng | như trên theo sản phẩm | 132.473 |

### 6.2 Vận hành `ops__`

| Bảng | Một dòng là | Nội dung | Số dòng |
|---|---|---|---:|
| `ops__delivery_sla` | thị trường × vùng × tháng | ngày giao TB/P90, % trễ | 608 |
| `ops__order_lifecycle` | 1 đơn (BR, shop) | thời gian ở mỗi trạng thái; trạng thái cuối khớp đơn không | 107.541 |
| `ops__returns` | thị trường × danh mục × tháng | tỷ lệ trả, lý do, giá trị | 234 |
| `ops__seller_scorecard` | người bán × tháng | doanh thu, % trễ, rating, ticket | 20.539 |

### 6.3 Phễu `funnel__` và hành trình `journey__`

| Bảng | Một dòng là | Nội dung | Số dòng |
|---|---|---|---:|
| `funnel__daily` | thị trường × ngày × kênh × thiết bị | phiên → xem → giỏ → thanh toán → mua, tỷ lệ từng bước | 835 |
| `funnel__product` | sản phẩm × tháng | xem, giỏ, mua, xem→mua, bỏ giỏ | 25.066 |
| `funnel__search_terms` | thị trường × từ khoá × tuần | số lần tìm, % không kết quả, % tìm rồi mua | 85.746 |
| `journey__customer_timeline` | 1 điểm chạm | phiên, tìm kiếm, mua, giao, review, ticket, trả hàng theo thời gian | 506.407 |
| `journey__customer_360` | 1 khách | đơn đầu/cuối, tổng chi, RFM, kênh chính, cảm xúc TB | 115.312 |
| `journey__path_to_purchase` | 1 đơn | số phiên, số ngày từ phiên đầu, kênh chạm đầu/cuối | 147.083 |

### 6.4 Trải nghiệm khách `cx__`

| Bảng | Một dòng là | Nội dung | Tạo bởi | Số dòng |
|---|---|---|---|---:|
| `cx__review_sentiment` | 1 review | review + sản phẩm + danh mục + đơn, cảm xúc, lệch sao↔nội dung, đơn có trễ không | dbt **incremental** (tag `nang`) | 4.675.548 |
| `cx__product_sentiment_monthly` | sản phẩm × tháng | số review, sao TB, % tiêu cực | dbt (tag `nang`) | 2.760.122 |
| `cx__complaint_topics` | danh mục × chủ đề | từ khoá chủ đề, số review, ví dụ | Spark ML (M4) | 50 |
| `cx__tickets_daily` | thị trường × ngày × intent | số ticket, % gắn đơn, mức khẩn | dbt | 58 |
| `cx__late_delivery_impact` | thị trường × khoảng trễ | sao TB, % tiêu cực, % có ticket, tỷ lệ mua lại | dbt | 6 |

### 6.5 Tìm kiếm `search__` (đầu vào chatbot)

| Bảng | Một dòng là | Nội dung | Số dòng |
|---|---|---|---:|
| `search__product_documents` | 1 sản phẩm | `doc_text` (tên, thương hiệu, danh mục, đặc điểm, tóm tắt review), giá, ảnh, `doc_hash` | 249.420 |
| `search__support_kb` | 1 intent | câu hỏi và câu trả lời mẫu | 27 |

### 6.6 Học máy `ml__` và gợi ý `reco__`

| Bảng | Một dòng là | Nội dung | Tạo bởi | Số dòng |
|---|---|---|---|---:|
| `ml__review_training` | 1 review | `text`, `label` (từ sao), `split` | dbt incremental (tag `nang`) | 4.223.780 |
| `ml__ticket_training` | 1 câu Bitext | `text`, `intent`, `split` | dbt | 24.635 |
| `ml__category_training` | 1 sản phẩm Amazon | `title`, `category_l1`, `split` | dbt | 244.510 |
| `ml__session_features` | 1 phiên | đặc trưng phiên, `label = converted` | dbt | 869.521 |
| `ml__ticket_intent_eval` | thị trường × mô hình | M2 dự đoán ↔ nhãn thật | dbt | 4 |
| `ml__model_runs` | 1 lần học | `model_name`, `version`, `metrics` (map), `model_uri`, `is_active` | Spark ML | 11 |
| `ml__session_purchase_scores` | 1 phiên (3 ngày gần nhất) | `p_purchase`, `converted` | Spark ML (M5) | 440.337 |
| `ml__m5_feature_importance` | 1 đặc trưng | độ quan trọng | Spark ML (M5) | 23 |
| `reco__interactions` | khách × sản phẩm | `n_views`, `n_add_to_cart`, `n_purchases`, `weight` (xem 1, giỏ 3, mua 5, review tốt +2) | dbt | 959.800 |
| `reco__user_top_n` | khách × hạng | top 10 gợi ý chưa mua, điểm | Spark ML (M6) | 300.802 |
| `reco__item_similar` | sản phẩm × hạng | 10 sản phẩm tương tự (cosine ALS) | Spark ML (M6) | 20.000 |

### 6.7 Chất lượng dữ liệu `dq__`

| Bảng | Một dòng là | Nội dung | Số dòng |
|---|---|---|---:|
| `dq__daily` | ngày × bảng × luật | số dòng bị chặn/sửa/cảnh báo | 52 |
| `dq__reconciliation` | ngày × thị trường × kiểm tra | `expected`, `actual`, `diff`, `passed` | 1.303 |
| `dq__freshness` | 1 bảng silver | lần cập nhật cuối, trễ so với mục tiêu | 9 |
| `dq__injected_vs_detected` | lượt sinh × kịch bản lỗi | đã chèn, đã bắt, tỷ lệ | 521 |

## 7. Cơ sở dữ liệu vận hành (PostgreSQL)

Một instance `postgres` (17 + pgvector), mỗi ứng dụng một DB và một user riêng:

| DB | Dùng cho | Ghi chú |
|---|---|---|
| `lakekeeper` | Metadata Iceberg catalog | mất DB này là mất "bảng nào ở đâu" ⇒ phải sao lưu |
| `airflow` | Metadata Airflow (DAG run, task, Asset event, pool, Variable) | |
| `superset` | Dashboard, chart, dataset | dựng lại được bằng script |
| `openmetadata`, `om_airflow` | Catalog, tag, lineage | |
| `nifi` | `ingest_checkpoint` (mốc tăng dần), `ingest_log` (mỗi lần nạp), `ingest_config_snapshot` | Trino đọc qua catalog `ops` |
| `serving` | pgvector cho chatbot | |
| `src-olist-db` (schema `olist`) | DB nguồn Olist | NiFi chỉ đọc |
| `src-shop-db` (schema `shop`) | DB nguồn shop | generator ghi (`shop_app`), NiFi chỉ đọc |

`nifi.ingest_log`:

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `id` | bigserial | |
| `table_key` | text | `<nguồn>.<schema>.<bảng>` |
| `target_table` | text | bảng bronze đích |
| `mode` | text | FULL / INCREMENTAL / STREAM |
| `batch_id` | text | trùng `_batch_id` ở bronze |
| `started_at`, `finished_at` | timestamptz | |
| `row_count` | bigint | |
| `status` | text | SUCCESS / FAILED / WARNING |
| `message` | text | |

## 8. Phụ lục: từ điển cột

Sinh tự động từ `iceberg.information_schema.columns` ngày 24/12/2026. Bronze: mọi cột dữ liệu là `varchar` nên chỉ liệt kê tên.

### 8.1 Bronze

**`bronze.amazon__item_metadata`** — `parent_asin`, `main_category`, `title`, `subtitle`, `author`, `average_rating`, `rating_number`, `price`, `store`, `features`, `description`, `categories`, `details`, `images`, `videos`, `bought_together`  
_kỹ thuật:_ `_raw`, `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_file_path`, `_file_size`, `_file_modified_ts`

**`bronze.amazon__reviews`** — `rating`, `title`, `text`, `images`, `asin`, `parent_asin`, `user_id`, `timestamp`, `helpful_vote`, `verified_purchase`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_file_path`, `_file_size`, `_file_modified_ts`

**`bronze.bitext__corpus`** — `flags`, `instruction`, `category`, `intent`, `response`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_file_path`, `_file_size`, `_file_modified_ts`

**`bronze.ecb__fx_daily`** — `date`, `currency`, `rate_per_eur`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_file_path`, `_file_size`, `_file_modified_ts`

**`bronze.generator__manifest`** — `run_id`, `mode`, `markets`, `seed`, `window`, `started_at`, `ended_at`, `counts`, `injected`, `ticket_labels`, `schema_version`  
_kỹ thuật:_ `_raw`, `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_file_path`, `_file_size`, `_file_modified_ts`

**`bronze.olist__customers`** — `customer_id`, `customer_unique_id`, `customer_zip_code_prefix`, `customer_city`, `customer_state`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__geolocation`** — `geolocation_zip_code_prefix`, `geolocation_lat`, `geolocation_lng`, `geolocation_city`, `geolocation_state`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__order_items`** — `order_id`, `order_item_id`, `product_id`, `seller_id`, `shipping_limit_date`, `price`, `freight_value`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__order_payments`** — `order_id`, `payment_sequential`, `payment_type`, `payment_installments`, `payment_value`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__order_reviews`** — `review_id`, `order_id`, `review_score`, `review_comment_title`, `review_comment_message`, `review_creation_date`, `review_answer_timestamp`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__orders`** — `order_id`, `customer_id`, `order_status`, `order_purchase_timestamp`, `order_approved_at`, `order_delivered_carrier_date`, `order_delivered_customer_date`, `order_estimated_delivery_date`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__product_category_name_translation`** — `product_category_name`, `product_category_name_english`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__products`** — `product_id`, `product_category_name`, `product_name_lenght`, `product_description_lenght`, `product_photos_qty`, `product_weight_g`, `product_length_cm`, `product_height_cm`, `product_width_cm`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.olist__sellers`** — `seller_id`, `seller_zip_code_prefix`, `seller_city`, `seller_state`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.shop__customers`** — `customer_id`, `market`, `full_name`, `email_hash`, `phone_hash`, `province`, `city`, `signup_ts`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.shop__order_lines`** — `order_id`, `line_no`, `asin`, `quantity`, `unit_price`, `line_total`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.shop__order_status_events`** — `event_id`, `order_id`, `market`, `status`, `previous_status`, `event_ts`, `sent_ts`  
_kỹ thuật:_ `_raw`, `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_key`, `_kafka_ts`

**`bronze.shop__orders`** — `order_id`, `market`, `customer_id`, `status`, `currency`, `subtotal`, `shipping_fee`, `discount`, `total`, `payment_method`, `created_at`, `paid_at`, `shipped_at`, `delivered_at`, `canceled_at`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.shop__products`** — `asin`, `title`, `brand`, `category_path`, `list_price_usd`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.shop__returns`** — `return_id`, `order_id`, `line_no`, `reason_code`, `requested_at`, `status`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.shop__reviews`** — `review_id`, `order_id`, `line_no`, `customer_id`, `asin`, `rating`, `title`, `body`, `created_at`, `updated_at`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`

**`bronze.support__tickets`** — `ticket_id`, `market`, `customer_id`, `channel`, `created_at`, `text`  
_kỹ thuật:_ `_raw`, `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_file_path`, `_file_size`, `_file_modified_ts`

**`bronze.uci_retail__invoices`** — `invoice`, `stockcode`, `description`, `quantity`, `invoicedate`, `price`, `customer_id`, `country`  
_kỹ thuật:_ `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_file_path`, `_file_size`, `_file_modified_ts`

**`bronze.web__ga4_events`** — `event_id`, `event_name`, `event_timestamp`, `event_ts`, `sent_ts`, `sent_sim_ts`, `market`, `user_pseudo_id`, `user_id`, `event_params`, `device`, `geo`, `traffic_source`, `ecommerce`, `items`, `schema_version`  
_kỹ thuật:_ `_raw`, `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_key`, `_kafka_ts`

### 8.2 Silver

<details><summary><code>silver._checkpoint</code> (4 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `job` | varchar |
| 2 | `source_table` | varchar |
| 3 | `watermark` | varchar |
| 4 | `updated_at` | timestamptz |

</details>

<details><summary><code>silver.ecom__category_map</code> (13 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `source_system` | varchar |
| 2 | `market` | varchar |
| 3 | `source_category` | varchar |
| 4 | `category_l1` | varchar |
| 5 | `category_l2` | varchar |
| 6 | `mapping_method` | varchar |
| 7 | `mapping_confidence` | double |
| 8 | `dq_flags` | array<varchar> |
| 9 | `_ingest_ts` | timestamptz |
| 10 | `_source` | varchar |
| 11 | `_batch_id` | varchar |
| 12 | `_silver_ts` | timestamptz |
| 13 | `n_products` | bigint |

</details>

<details><summary><code>silver.ecom__customers</code> (21 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `customer_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `source_customer_id` | varchar |
| 5 | `source_customer_ids` | array<varchar> |
| 6 | `n_source_ids` | integer |
| 7 | `country` | varchar |
| 8 | `region` | varchar |
| 9 | `city` | varchar |
| 10 | `zip_code_prefix` | varchar |
| 11 | `lat` | double |
| 12 | `lng` | double |
| 13 | `first_seen_ts` | timestamptz |
| 14 | `is_guest` | boolean |
| 15 | `is_synthetic` | boolean |
| 16 | `dq_flags` | array<varchar> |
| 17 | `_ingest_ts` | timestamptz |
| 18 | `_source` | varchar |
| 19 | `_batch_id` | varchar |
| 20 | `_silver_ts` | timestamptz |
| 21 | `updated_at` | timestamptz |

</details>

<details><summary><code>silver.ecom__event_items</code> (23 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `event_id` | varchar |
| 2 | `item_index` | integer |
| 3 | `market` | varchar |
| 4 | `event_name` | varchar |
| 5 | `event_ts` | timestamptz |
| 6 | `event_date_local` | date |
| 7 | `session_id` | varchar |
| 8 | `product_key` | varchar |
| 9 | `item_id` | varchar |
| 10 | `item_name` | varchar |
| 11 | `item_brand` | varchar |
| 12 | `item_category` | varchar |
| 13 | `currency` | varchar |
| 14 | `price_local` | decimal(14,2) |
| 15 | `fx_rate_to_usd` | decimal(18,12) |
| 16 | `price_usd` | decimal(14,2) |
| 17 | `quantity` | integer |
| 18 | `coupon` | varchar |
| 19 | `dq_flags` | array<varchar> |
| 20 | `_ingest_ts` | timestamptz |
| 21 | `_source` | varchar |
| 22 | `_batch_id` | varchar |
| 23 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__event_receipts</code> (7 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `kafka_topic` | varchar |
| 2 | `kafka_partition` | integer |
| 3 | `kafka_offset` | bigint |
| 4 | `event_id` | varchar |
| 5 | `market` | varchar |
| 6 | `_batch_id` | varchar |
| 7 | `_ingest_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__events</code> (45 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `event_id` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `event_name` | varchar |
| 5 | `event_ts` | timestamptz |
| 6 | `event_date_local` | date |
| 7 | `session_id` | varchar |
| 8 | `user_pseudo_id` | varchar |
| 9 | `customer_key` | varchar |
| 10 | `device_category` | varchar |
| 11 | `os` | varchar |
| 12 | `is_app` | boolean |
| 13 | `country` | varchar |
| 14 | `region` | varchar |
| 15 | `city` | varchar |
| 16 | `traffic_source` | varchar |
| 17 | `traffic_medium` | varchar |
| 18 | `campaign` | varchar |
| 19 | `ga_session_id` | bigint |
| 20 | `ga_session_number` | integer |
| 21 | `page_location` | varchar |
| 22 | `search_term` | varchar |
| 23 | `search_term_norm` | varchar |
| 24 | `search_lang` | varchar |
| 25 | `n_results` | integer |
| 26 | `item_list_name` | varchar |
| 27 | `payment_type` | varchar |
| 28 | `engagement_time_ms` | bigint |
| 29 | `transaction_order_key` | varchar |
| 30 | `currency` | varchar |
| 31 | `value_local` | decimal(14,2) |
| 32 | `shipping_local` | decimal(14,2) |
| 33 | `fx_rate_to_usd` | decimal(18,12) |
| 34 | `value_usd` | decimal(14,2) |
| 35 | `n_items` | integer |
| 36 | `schema_version` | integer |
| 37 | `is_late_arrival` | boolean |
| 38 | `pipeline_latency_s` | bigint |
| 39 | `sent_ts` | timestamptz |
| 40 | `is_synthetic` | boolean |
| 41 | `dq_flags` | array<varchar> |
| 42 | `_ingest_ts` | timestamptz |
| 43 | `_source` | varchar |
| 44 | `_batch_id` | varchar |
| 45 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__fx_rates</code> (10 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `rate_date` | date |
| 2 | `currency` | varchar |
| 3 | `rate_to_usd` | decimal(18,12) |
| 4 | `fx_source` | varchar |
| 5 | `is_carried_forward` | boolean |
| 6 | `dq_flags` | array<varchar> |
| 7 | `_ingest_ts` | timestamptz |
| 8 | `_source` | varchar |
| 9 | `_batch_id` | varchar |
| 10 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__generator_injected</code> (12 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `run_id` | varchar |
| 2 | `scenario` | varchar |
| 3 | `n_injected` | bigint |
| 4 | `event_ids` | array<varchar> |
| 5 | `session_ids` | array<varchar> |
| 6 | `order_ids` | array<varchar> |
| 7 | `started_ts` | timestamptz |
| 8 | `ended_ts` | timestamptz |
| 9 | `_ingest_ts` | timestamptz |
| 10 | `_source` | varchar |
| 11 | `_batch_id` | varchar |
| 12 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__generator_runs</code> (15 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `run_id` | varchar |
| 2 | `source_system` | varchar |
| 3 | `mode` | varchar |
| 4 | `markets` | array<varchar> |
| 5 | `seed` | bigint |
| 6 | `window` | varchar |
| 7 | `started_ts` | timestamptz |
| 8 | `ended_ts` | timestamptz |
| 9 | `counts` | map(varchar, bigint) |
| 10 | `schema_version` | integer |
| 11 | `dq_flags` | array<varchar> |
| 12 | `_ingest_ts` | timestamptz |
| 13 | `_source` | varchar |
| 14 | `_batch_id` | varchar |
| 15 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__generator_ticket_labels</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `ticket_key` | varchar |
| 2 | `run_id` | varchar |
| 3 | `intent_true` | varchar |
| 4 | `order_key` | varchar |
| 5 | `_ingest_ts` | timestamptz |
| 6 | `_source` | varchar |
| 7 | `_batch_id` | varchar |
| 8 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__geolocation</code> (14 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `zip_code_prefix` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `country` | varchar |
| 5 | `lat` | double |
| 6 | `lng` | double |
| 7 | `city` | varchar |
| 8 | `state` | varchar |
| 9 | `n_points` | integer |
| 10 | `dq_flags` | array<varchar> |
| 11 | `_ingest_ts` | timestamptz |
| 12 | `_source` | varchar |
| 13 | `_batch_id` | varchar |
| 14 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__markets</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market_name` | varchar |
| 4 | `country_code` | varchar |
| 5 | `currency` | varchar |
| 6 | `timezone` | varchar |
| 7 | `text_language` | varchar |
| 8 | `search_language` | varchar |

</details>

<details><summary><code>silver.ecom__order_items</code> (24 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `order_key` | varchar |
| 2 | `line_no` | integer |
| 3 | `source_system` | varchar |
| 4 | `market` | varchar |
| 5 | `source_order_id` | varchar |
| 6 | `product_key` | varchar |
| 7 | `seller_key` | varchar |
| 8 | `quantity` | integer |
| 9 | `unit_price_local` | decimal(14,2) |
| 10 | `line_value_local` | decimal(14,2) |
| 11 | `freight_value_local` | decimal(14,2) |
| 12 | `currency` | varchar |
| 13 | `line_value_usd` | decimal(14,2) |
| 14 | `shipping_limit_ts` | timestamptz |
| 15 | `updated_at` | timestamptz |
| 16 | `is_synthetic` | boolean |
| 17 | `dq_flags` | array<varchar> |
| 18 | `_ingest_ts` | timestamptz |
| 19 | `_source` | varchar |
| 20 | `_batch_id` | varchar |
| 21 | `_silver_ts` | timestamptz |
| 22 | `unit_price_usd` | decimal(14,2) |
| 23 | `freight_value_usd` | decimal(14,2) |
| 24 | `fx_rate_to_usd` | decimal(18,12) |

</details>

<details><summary><code>silver.ecom__order_status_history</code> (15 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `order_key` | varchar |
| 2 | `status` | varchar |
| 3 | `status_ts` | timestamptz |
| 4 | `source_system` | varchar |
| 5 | `market` | varchar |
| 6 | `source_status` | varchar |
| 7 | `previous_status` | varchar |
| 8 | `source_event_id` | varchar |
| 9 | `status_date_local` | date |
| 10 | `derived_from` | varchar |
| 11 | `dq_flags` | array<varchar> |
| 12 | `_ingest_ts` | timestamptz |
| 13 | `_source` | varchar |
| 14 | `_batch_id` | varchar |
| 15 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__orders</code> (42 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `order_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `source_order_id` | varchar |
| 5 | `customer_key` | varchar |
| 6 | `source_customer_id` | varchar |
| 7 | `status` | varchar |
| 8 | `source_status` | varchar |
| 9 | `purchase_ts` | timestamptz |
| 10 | `paid_ts` | timestamptz |
| 11 | `shipped_ts` | timestamptz |
| 12 | `delivered_ts` | timestamptz |
| 13 | `canceled_ts` | timestamptz |
| 14 | `estimated_delivery_date` | date |
| 15 | `purchase_date_local` | date |
| 16 | `currency` | varchar |
| 17 | `items_value_local` | decimal(14,2) |
| 18 | `freight_value_local` | decimal(14,2) |
| 19 | `discount_local` | decimal(14,2) |
| 20 | `order_value_local` | decimal(14,2) |
| 21 | `order_value_usd` | decimal(14,2) |
| 22 | `payment_method` | varchar |
| 23 | `n_lines` | integer |
| 24 | `n_units` | integer |
| 25 | `n_products` | integer |
| 26 | `n_sellers` | integer |
| 27 | `delivery_days` | double |
| 28 | `delay_days` | integer |
| 29 | `is_late` | boolean |
| 30 | `is_valid_sale` | boolean |
| 31 | `has_timestamp_issue` | boolean |
| 32 | `is_synthetic` | boolean |
| 33 | `updated_at` | timestamptz |
| 34 | `dq_flags` | array<varchar> |
| 35 | `_ingest_ts` | timestamptz |
| 36 | `_source` | varchar |
| 37 | `_batch_id` | varchar |
| 38 | `_silver_ts` | timestamptz |
| 39 | `items_value_usd` | decimal(14,2) |
| 40 | `freight_value_usd` | decimal(14,2) |
| 41 | `discount_usd` | decimal(14,2) |
| 42 | `fx_rate_to_usd` | decimal(18,12) |

</details>

<details><summary><code>silver.ecom__payments</code> (20 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `order_key` | varchar |
| 2 | `payment_seq` | integer |
| 3 | `source_system` | varchar |
| 4 | `market` | varchar |
| 5 | `source_order_id` | varchar |
| 6 | `payment_method` | varchar |
| 7 | `source_payment_type` | varchar |
| 8 | `installments` | integer |
| 9 | `currency` | varchar |
| 10 | `payment_value_local` | decimal(14,2) |
| 11 | `payment_value_usd` | decimal(14,2) |
| 12 | `updated_at` | timestamptz |
| 13 | `is_synthetic` | boolean |
| 14 | `dq_flags` | array<varchar> |
| 15 | `_ingest_ts` | timestamptz |
| 16 | `_source` | varchar |
| 17 | `_batch_id` | varchar |
| 18 | `_silver_ts` | timestamptz |
| 19 | `paid_ts` | timestamptz |
| 20 | `fx_rate_to_usd` | decimal(18,12) |

</details>

<details><summary><code>silver.ecom__products</code> (36 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `product_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `source_product_id` | varchar |
| 5 | `title` | varchar |
| 6 | `brand` | varchar |
| 7 | `main_image_url` | varchar |
| 8 | `source_category` | varchar |
| 9 | `category_l1` | varchar |
| 10 | `category_l2` | varchar |
| 11 | `name_length` | integer |
| 12 | `description_length` | integer |
| 13 | `photos_qty` | integer |
| 14 | `weight_g` | integer |
| 15 | `length_cm` | integer |
| 16 | `height_cm` | integer |
| 17 | `width_cm` | integer |
| 18 | `is_synthetic` | boolean |
| 19 | `dq_flags` | array<varchar> |
| 20 | `_ingest_ts` | timestamptz |
| 21 | `_source` | varchar |
| 22 | `_batch_id` | varchar |
| 23 | `_silver_ts` | timestamptz |
| 24 | `store` | varchar |
| 25 | `mapping_method` | varchar |
| 26 | `category_path` | array<varchar> |
| 27 | `features_text` | varchar |
| 28 | `description_text` | varchar |
| 29 | `attributes` | map<varchar,varchar> |
| 30 | `list_price_local` | decimal(14,2) |
| 31 | `currency` | varchar |
| 32 | `list_price_usd` | decimal(14,2) |
| 33 | `average_rating` | double |
| 34 | `rating_number` | integer |
| 35 | `n_descriptions` | bigint |
| 36 | `first_seen_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__rejected</code> (10 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `source_table` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `record_key` | varchar |
| 5 | `rule_codes` | array<varchar> |
| 6 | `reason` | varchar |
| 7 | `raw_record` | varchar |
| 8 | `_batch_id` | varchar |
| 9 | `_ingest_ts` | timestamptz |
| 10 | `rejected_at` | timestamptz |

</details>

<details><summary><code>silver.ecom__returns</code> (24 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `return_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `source_return_id` | varchar |
| 5 | `order_key` | varchar |
| 6 | `product_key` | varchar |
| 7 | `customer_key` | varchar |
| 8 | `quantity` | integer |
| 9 | `returned_ts` | timestamptz |
| 10 | `return_date_local` | date |
| 11 | `reason_code` | varchar |
| 12 | `status` | varchar |
| 13 | `currency` | varchar |
| 14 | `return_value_local` | decimal(14,2) |
| 15 | `fx_rate_to_usd` | decimal(18,12) |
| 16 | `return_value_usd` | decimal(14,2) |
| 17 | `is_synthetic` | boolean |
| 18 | `dq_flags` | array<varchar> |
| 19 | `_ingest_ts` | timestamptz |
| 20 | `_source` | varchar |
| 21 | `_batch_id` | varchar |
| 22 | `_silver_ts` | timestamptz |
| 23 | `line_no` | integer |
| 24 | `updated_at` | timestamptz |

</details>

<details><summary><code>silver.ecom__reviews</code> (28 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `review_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `source_review_id` | varchar |
| 5 | `order_key` | varchar |
| 6 | `product_key` | varchar |
| 7 | `customer_key` | varchar |
| 8 | `rating` | integer |
| 9 | `title` | varchar |
| 10 | `body` | varchar |
| 11 | `language` | varchar |
| 12 | `created_ts` | timestamptz |
| 13 | `created_date_local` | date |
| 14 | `answered_ts` | timestamptz |
| 15 | `helpful_votes` | integer |
| 16 | `is_verified_purchase` | boolean |
| 17 | `sentiment_label` | varchar |
| 18 | `sentiment_score` | double |
| 19 | `sentiment_model` | varchar |
| 20 | `aspects` | array<varchar> |
| 21 | `is_rating_text_mismatch` | boolean |
| 22 | `is_synthetic` | boolean |
| 23 | `updated_at` | timestamptz |
| 24 | `dq_flags` | array<varchar> |
| 25 | `_ingest_ts` | timestamptz |
| 26 | `_source` | varchar |
| 27 | `_batch_id` | varchar |
| 28 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__sellers</code> (17 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `seller_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `source_seller_id` | varchar |
| 5 | `country` | varchar |
| 6 | `region` | varchar |
| 7 | `city` | varchar |
| 8 | `zip_code_prefix` | varchar |
| 9 | `lat` | double |
| 10 | `lng` | double |
| 11 | `is_synthetic` | boolean |
| 12 | `dq_flags` | array<varchar> |
| 13 | `_ingest_ts` | timestamptz |
| 14 | `_source` | varchar |
| 15 | `_batch_id` | varchar |
| 16 | `_silver_ts` | timestamptz |
| 17 | `seller_name` | varchar |

</details>

<details><summary><code>silver.ecom__sessions</code> (35 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `session_id` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `user_pseudo_id` | varchar |
| 5 | `customer_key` | varchar |
| 6 | `session_start_ts` | timestamptz |
| 7 | `session_end_ts` | timestamptz |
| 8 | `session_date_local` | date |
| 9 | `duration_s` | bigint |
| 10 | `device_category` | varchar |
| 11 | `traffic_source` | varchar |
| 12 | `traffic_medium` | varchar |
| 13 | `campaign` | varchar |
| 14 | `landing_page` | varchar |
| 15 | `n_events` | integer |
| 16 | `n_page_views` | integer |
| 17 | `n_searches` | integer |
| 18 | `n_zero_result_searches` | integer |
| 19 | `n_items_viewed` | integer |
| 20 | `n_add_to_cart` | integer |
| 21 | `reached_view_item` | boolean |
| 22 | `reached_add_to_cart` | boolean |
| 23 | `reached_checkout` | boolean |
| 24 | `reached_payment` | boolean |
| 25 | `converted` | boolean |
| 26 | `order_key` | varchar |
| 27 | `purchase_value_local` | decimal(14,2) |
| 28 | `purchase_value_usd` | decimal(14,2) |
| 29 | `is_bot` | boolean |
| 30 | `is_synthetic` | boolean |
| 31 | `dq_flags` | array<varchar> |
| 32 | `_ingest_ts` | timestamptz |
| 33 | `_source` | varchar |
| 34 | `_batch_id` | varchar |
| 35 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__support_kb</code> (13 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `kb_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `intent` | varchar |
| 5 | `intent_group` | varchar |
| 6 | `question_example` | varchar |
| 7 | `answer_template` | varchar |
| 8 | `language_flags` | varchar |
| 9 | `dq_flags` | array<varchar> |
| 10 | `_ingest_ts` | timestamptz |
| 11 | `_source` | varchar |
| 12 | `_batch_id` | varchar |
| 13 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ecom__support_tickets</code> (24 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `ticket_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `source_ticket_id` | varchar |
| 5 | `order_key` | varchar |
| 6 | `customer_key` | varchar |
| 7 | `channel` | varchar |
| 8 | `created_ts` | timestamptz |
| 9 | `created_date_local` | date |
| 10 | `text` | varchar |
| 11 | `language` | varchar |
| 12 | `intent_pred` | varchar |
| 13 | `intent_confidence` | double |
| 14 | `intent_model` | varchar |
| 15 | `intent_group` | varchar |
| 16 | `sentiment_label` | varchar |
| 17 | `sentiment_score` | double |
| 18 | `urgency` | varchar |
| 19 | `is_synthetic` | boolean |
| 20 | `dq_flags` | array<varchar> |
| 21 | `_ingest_ts` | timestamptz |
| 22 | `_source` | varchar |
| 23 | `_batch_id` | varchar |
| 24 | `_silver_ts` | timestamptz |

</details>

<details><summary><code>silver.ref__amazon_category_l1</code> (4 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `source_category` | varchar |
| 2 | `category_l1` | varchar |
| 3 | `mapping_method` | varchar |
| 4 | `is_physical` | boolean |

</details>

<details><summary><code>silver.ref__vn_provinces</code> (3 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `province_code` | varchar |
| 2 | `province_name` | varchar |
| 3 | `province_name_ascii` | varchar |

</details>

<details><summary><code>silver.ref__vnd_usd_monthly</code> (7 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `rate_month` | date |
| 2 | `currency` | varchar |
| 3 | `vnd_per_usd` | decimal(12,2) |
| 4 | `n_days` | integer |
| 5 | `fx_source` | varchar |
| 6 | `source_name` | varchar |
| 7 | `retrieved_date` | date |

</details>

### 8.3 Gold

<details><summary><code>gold.cx__complaint_topics</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `category_l1` | varchar |
| 2 | `topic_id` | integer |
| 3 | `top_terms` | varchar |
| 4 | `n_reviews` | integer |
| 5 | `avg_rating` | double |
| 6 | `example_review` | varchar |
| 7 | `model_version` | varchar |
| 8 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.cx__late_delivery_impact</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `delay_bucket` | varchar |
| 3 | `n_orders` | bigint |
| 4 | `avg_review_rating` | double |
| 5 | `pct_negative_review` | double |
| 6 | `pct_with_ticket` | double |
| 7 | `repurchase_rate` | double |
| 8 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.cx__product_sentiment_monthly</code> (12 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `product_key` | varchar |
| 2 | `review_month` | date |
| 3 | `product_title` | varchar |
| 4 | `category_l1` | varchar |
| 5 | `markets` | varchar |
| 6 | `n_reviews` | bigint |
| 7 | `avg_rating` | double |
| 8 | `pct_negative` | double |
| 9 | `avg_sentiment_score` | double |
| 10 | `top_aspect` | varchar |
| 11 | `avg_rating_change` | double |
| 12 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.cx__review_sentiment</code> (30 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `review_key` | varchar |
| 2 | `source_system` | varchar |
| 3 | `market` | varchar |
| 4 | `order_key` | varchar |
| 5 | `product_key` | varchar |
| 6 | `customer_key` | varchar |
| 7 | `product_title` | varchar |
| 8 | `category_l1` | varchar |
| 9 | `category_l2` | varchar |
| 10 | `rating` | integer |
| 11 | `title` | varchar |
| 12 | `body` | varchar |
| 13 | `language` | varchar |
| 14 | `created_ts` | timestamptz |
| 15 | `created_date_local` | date |
| 16 | `review_month` | date |
| 17 | `helpful_votes` | integer |
| 18 | `is_verified_purchase` | boolean |
| 19 | `sentiment_label` | varchar |
| 20 | `sentiment_score` | double |
| 21 | `sentiment_model` | varchar |
| 22 | `aspects` | array<varchar> |
| 23 | `is_rating_text_mismatch` | boolean |
| 24 | `is_late` | boolean |
| 25 | `delay_days` | integer |
| 26 | `rating_label` | varchar |
| 27 | `is_synthetic` | boolean |
| 28 | `has_dq_flags` | boolean |
| 29 | `_src_ts` | timestamptz |
| 30 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.cx__tickets_daily</code> (11 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `ticket_date` | date |
| 3 | `intent` | varchar |
| 4 | `n_tickets` | bigint |
| 5 | `pct_linked_order` | double |
| 6 | `pct_late_order` | double |
| 7 | `avg_sentiment_score` | double |
| 8 | `n_high_urgency` | bigint |
| 9 | `n_medium_urgency` | bigint |
| 10 | `n_low_urgency` | bigint |
| 11 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.dq__daily</code> (9 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `load_date` | date |
| 2 | `source_system` | varchar |
| 3 | `table_name` | varchar |
| 4 | `rule` | varchar |
| 5 | `action` | varchar |
| 6 | `n_rows_hit` | bigint |
| 7 | `n_rows_table` | bigint |
| 8 | `pct_rows` | double |
| 9 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.dq__freshness</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `table_name` | varchar |
| 2 | `target_minutes` | integer |
| 3 | `last_ingest_ts` | timestamptz |
| 4 | `last_silver_ts` | timestamptz |
| 5 | `n_rows` | bigint |
| 6 | `minutes_since_silver` | bigint |
| 7 | `is_fresh` | boolean |
| 8 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.dq__injected_vs_detected</code> (10 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `run_id` | varchar |
| 2 | `run_date` | date |
| 3 | `scenario` | varchar |
| 4 | `n_injected` | bigint |
| 5 | `n_found` | bigint |
| 6 | `n_detected` | bigint |
| 7 | `detection_rate` | double |
| 8 | `detection_rate_arrived` | double |
| 9 | `passed` | boolean |
| 10 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.dq__reconciliation</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `check_date` | date |
| 2 | `market` | varchar |
| 3 | `check_name` | varchar |
| 4 | `expected` | bigint |
| 5 | `actual` | bigint |
| 6 | `diff` | bigint |
| 7 | `passed` | boolean |
| 8 | `note` | varchar |

</details>

<details><summary><code>gold.funnel__daily</code> (20 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `session_date` | date |
| 3 | `traffic_source` | varchar |
| 4 | `traffic_medium` | varchar |
| 5 | `device_category` | varchar |
| 6 | `n_sessions` | bigint |
| 7 | `n_view_item` | bigint |
| 8 | `n_add_to_cart` | bigint |
| 9 | `n_checkout` | bigint |
| 10 | `n_payment` | bigint |
| 11 | `n_purchase` | bigint |
| 12 | `pct_view_item` | double |
| 13 | `pct_view_to_cart` | double |
| 14 | `pct_cart_to_checkout` | double |
| 15 | `pct_checkout_to_purchase` | double |
| 16 | `conversion_rate` | double |
| 17 | `purchase_value_usd` | decimal(38,2) |
| 18 | `avg_duration_s` | double |
| 19 | `is_synthetic` | boolean |
| 20 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.funnel__product</code> (19 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `product_key` | varchar |
| 3 | `title` | varchar |
| 4 | `category_l1` | varchar |
| 5 | `category_l2` | varchar |
| 6 | `event_month` | date |
| 7 | `n_views` | bigint |
| 8 | `n_view_sessions` | bigint |
| 9 | `n_add_to_cart` | bigint |
| 10 | `n_cart_sessions` | bigint |
| 11 | `n_remove_from_cart` | bigint |
| 12 | `n_purchase_sessions` | bigint |
| 13 | `n_units_purchased` | bigint |
| 14 | `purchase_value_usd` | decimal(38,2) |
| 15 | `view_to_purchase_rate` | double |
| 16 | `cart_abandon_rate` | double |
| 17 | `view_rank` | bigint |
| 18 | `is_high_view_low_buy` | boolean |
| 19 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.funnel__search_terms</code> (10 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `search_term_norm` | varchar |
| 3 | `search_lang` | varchar |
| 4 | `search_week` | date |
| 5 | `n_searches` | bigint |
| 6 | `n_sessions` | bigint |
| 7 | `pct_zero_results` | double |
| 8 | `pct_sessions_converted` | double |
| 9 | `top_category_viewed` | varchar |
| 10 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.journey__customer_360</code> (31 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `customer_key` | varchar |
| 2 | `market` | varchar |
| 3 | `source_system` | varchar |
| 4 | `country` | varchar |
| 5 | `region` | varchar |
| 6 | `city` | varchar |
| 7 | `first_seen_ts` | timestamptz |
| 8 | `is_guest` | boolean |
| 9 | `first_order_ts` | timestamptz |
| 10 | `last_order_ts` | timestamptz |
| 11 | `n_orders` | bigint |
| 12 | `currency` | varchar |
| 13 | `total_spend_local` | decimal(38,2) |
| 14 | `total_spend_usd` | decimal(38,2) |
| 15 | `aov_usd` | decimal(14,2) |
| 16 | `avg_days_between_orders` | double |
| 17 | `recency_days` | bigint |
| 18 | `r_score` | bigint |
| 19 | `f_score` | bigint |
| 20 | `m_score` | bigint |
| 21 | `rfm_segment` | varchar |
| 22 | `n_sessions` | bigint |
| 23 | `n_sessions_30d` | bigint |
| 24 | `main_channel` | varchar |
| 25 | `n_tickets` | bigint |
| 26 | `n_reviews` | bigint |
| 27 | `avg_review_rating` | double |
| 28 | `avg_sentiment_score` | double |
| 29 | `has_return` | boolean |
| 30 | `is_synthetic` | boolean |
| 31 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.journey__customer_timeline</code> (9 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `customer_key` | varchar |
| 2 | `market` | varchar |
| 3 | `touch_ts` | timestamptz |
| 4 | `touch_type` | varchar |
| 5 | `ref_key` | varchar |
| 6 | `summary` | varchar |
| 7 | `attributes` | map<varchar,varchar> |
| 8 | `touch_seq` | bigint |
| 9 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.journey__path_to_purchase</code> (15 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `order_key` | varchar |
| 2 | `market` | varchar |
| 3 | `customer_key` | varchar |
| 4 | `purchase_ts` | timestamptz |
| 5 | `order_value_usd` | decimal(14,2) |
| 6 | `n_sessions` | bigint |
| 7 | `days_first_session_to_purchase` | double |
| 8 | `first_touch_source` | varchar |
| 9 | `first_touch_medium` | varchar |
| 10 | `last_touch_source` | varchar |
| 11 | `last_touch_device` | varchar |
| 12 | `n_searches` | bigint |
| 13 | `n_items_viewed` | bigint |
| 14 | `has_converting_session` | boolean |
| 15 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ml__category_training</code> (5 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `product_key` | varchar |
| 2 | `title` | varchar |
| 3 | `category_l1` | varchar |
| 4 | `split` | varchar |
| 5 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ml__m5_feature_importance</code> (4 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `feature` | varchar |
| 2 | `importance` | double |
| 3 | `model_version` | varchar |
| 4 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ml__model_runs</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `model_name` | varchar |
| 2 | `version` | varchar |
| 3 | `trained_at` | timestamptz |
| 4 | `train_rows` | bigint |
| 5 | `metrics` | map<varchar,double> |
| 6 | `model_uri` | varchar |
| 7 | `is_active` | boolean |
| 8 | `params` | varchar |

</details>

<details><summary><code>gold.ml__review_training</code> (9 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `review_key` | varchar |
| 2 | `product_key` | varchar |
| 3 | `language` | varchar |
| 4 | `text` | varchar |
| 5 | `label` | varchar |
| 6 | `rating` | integer |
| 7 | `split` | varchar |
| 8 | `_src_ts` | timestamptz |
| 9 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ml__session_features</code> (21 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `session_id` | varchar |
| 2 | `market` | varchar |
| 3 | `session_date_local` | date |
| 4 | `start_hour_local` | bigint |
| 5 | `start_dow_local` | bigint |
| 6 | `device_category` | varchar |
| 7 | `traffic_source` | varchar |
| 8 | `traffic_medium` | varchar |
| 9 | `is_logged_in` | boolean |
| 10 | `is_returning` | boolean |
| 11 | `duration_s` | bigint |
| 12 | `n_events` | integer |
| 13 | `n_page_views` | integer |
| 14 | `n_searches` | integer |
| 15 | `n_zero_result_searches` | integer |
| 16 | `n_items_viewed` | integer |
| 17 | `n_distinct_products_viewed` | bigint |
| 18 | `avg_viewed_price_usd` | decimal(14,2) |
| 19 | `n_add_to_cart` | integer |
| 20 | `label` | boolean |
| 21 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ml__session_purchase_scores</code> (11 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `session_id` | varchar |
| 2 | `market` | varchar |
| 3 | `session_date_local` | date |
| 4 | `device_category` | varchar |
| 5 | `traffic_medium` | varchar |
| 6 | `n_items_viewed` | double |
| 7 | `n_add_to_cart` | double |
| 8 | `p_purchase` | double |
| 9 | `converted` | boolean |
| 10 | `model_version` | varchar |
| 11 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ml__ticket_intent_eval</code> (8 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `ticket_date` | date |
| 3 | `n_tickets` | bigint |
| 4 | `n_predicted` | bigint |
| 5 | `n_correct` | bigint |
| 6 | `accuracy` | double |
| 7 | `intent_model` | varchar |
| 8 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ml__ticket_training</code> (6 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `kb_key` | varchar |
| 2 | `text` | varchar |
| 3 | `intent` | varchar |
| 4 | `intent_group` | varchar |
| 5 | `split` | varchar |
| 6 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ops__delivery_sla</code> (10 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `region` | varchar |
| 3 | `order_month` | date |
| 4 | `n_delivered` | bigint |
| 5 | `avg_delivery_days` | double |
| 6 | `p90_delivery_days` | double |
| 7 | `n_late` | bigint |
| 8 | `pct_late` | double |
| 9 | `avg_delay_days_late` | double |
| 10 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ops__order_lifecycle</code> (20 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `order_key` | varchar |
| 2 | `market` | varchar |
| 3 | `source_system` | varchar |
| 4 | `placed_ts` | timestamptz |
| 5 | `paid_ts` | timestamptz |
| 6 | `shipped_ts` | timestamptz |
| 7 | `delivered_ts` | timestamptz |
| 8 | `canceled_ts` | timestamptz |
| 9 | `returned_ts` | timestamptz |
| 10 | `hours_placed` | decimal(26,6) |
| 11 | `hours_paid` | decimal(26,6) |
| 12 | `hours_shipped` | decimal(26,6) |
| 13 | `n_status_changes` | bigint |
| 14 | `last_history_status` | varchar |
| 15 | `last_history_ts` | timestamptz |
| 16 | `has_backward_change` | boolean |
| 17 | `order_status` | varchar |
| 18 | `status_matches_order` | boolean |
| 19 | `purchase_date_local` | date |
| 20 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ops__returns</code> (13 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `category_l1` | varchar |
| 3 | `return_month` | date |
| 4 | `currency` | varchar |
| 5 | `n_return_lines` | bigint |
| 6 | `n_orders_with_return` | bigint |
| 7 | `n_units_returned` | bigint |
| 8 | `return_value_local` | decimal(38,2) |
| 9 | `return_value_usd` | decimal(38,2) |
| 10 | `n_units_sold` | bigint |
| 11 | `unit_return_rate` | double |
| 12 | `top_reason` | varchar |
| 13 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.ops__seller_scorecard</code> (16 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `seller_key` | varchar |
| 3 | `order_month` | date |
| 4 | `seller_region` | varchar |
| 5 | `seller_city` | varchar |
| 6 | `currency` | varchar |
| 7 | `n_orders` | bigint |
| 8 | `n_units` | bigint |
| 9 | `items_value_local` | decimal(38,2) |
| 10 | `items_value_usd` | decimal(38,2) |
| 11 | `n_delivered` | bigint |
| 12 | `n_late` | bigint |
| 13 | `pct_late` | double |
| 14 | `avg_review_rating` | double |
| 15 | `n_reviewed_orders` | bigint |
| 16 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.reco__interactions</code> (11 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `customer_key` | varchar |
| 2 | `market` | varchar |
| 3 | `product_key` | varchar |
| 4 | `n_views` | bigint |
| 5 | `n_add_to_cart` | bigint |
| 6 | `n_purchases` | bigint |
| 7 | `n_units` | bigint |
| 8 | `n_good_reviews` | bigint |
| 9 | `weight` | double |
| 10 | `last_ts` | timestamptz |
| 11 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.reco__item_similar</code> (6 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `product_key` | varchar |
| 2 | `rank` | integer |
| 3 | `similar_product_key` | varchar |
| 4 | `score` | double |
| 5 | `model_version` | varchar |
| 6 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.reco__user_top_n</code> (7 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `customer_key` | varchar |
| 2 | `market` | varchar |
| 3 | `rank` | integer |
| 4 | `product_key` | varchar |
| 5 | `score` | double |
| 6 | `model_version` | varchar |
| 7 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.sales__category_monthly</code> (12 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `category_l1` | varchar |
| 3 | `category_l2` | varchar |
| 4 | `sale_month` | date |
| 5 | `currency` | varchar |
| 6 | `n_orders` | bigint |
| 7 | `n_units` | bigint |
| 8 | `items_value_local` | decimal(38,2) |
| 9 | `items_value_usd` | decimal(38,2) |
| 10 | `avg_unit_price_local` | decimal(14,2) |
| 11 | `return_rate` | double |
| 12 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.sales__daily</code> (17 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `sale_date` | date |
| 3 | `currency` | varchar |
| 4 | `n_orders` | bigint |
| 5 | `n_units` | bigint |
| 6 | `items_value_local` | decimal(38,2) |
| 7 | `freight_value_local` | decimal(38,2) |
| 8 | `order_value_local` | decimal(38,2) |
| 9 | `avg_order_value_local` | decimal(14,2) |
| 10 | `n_late` | bigint |
| 11 | `items_value_usd` | decimal(38,2) |
| 12 | `order_value_usd` | decimal(38,2) |
| 13 | `avg_order_value_usd` | decimal(14,2) |
| 14 | `n_customers` | bigint |
| 15 | `n_new_customers` | bigint |
| 16 | `pct_new_customers` | double |
| 17 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.sales__orders_wide</code> (47 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `order_key` | varchar |
| 2 | `market` | varchar |
| 3 | `source_system` | varchar |
| 4 | `source_order_id` | varchar |
| 5 | `source_customer_id` | varchar |
| 6 | `customer_key` | varchar |
| 7 | `customer_region` | varchar |
| 8 | `customer_city` | varchar |
| 9 | `status` | varchar |
| 10 | `source_status` | varchar |
| 11 | `is_valid_sale` | boolean |
| 12 | `purchase_ts` | timestamptz |
| 13 | `purchase_date_local` | date |
| 14 | `purchase_month` | date |
| 15 | `paid_ts` | timestamptz |
| 16 | `shipped_ts` | timestamptz |
| 17 | `delivered_ts` | timestamptz |
| 18 | `estimated_delivery_date` | date |
| 19 | `delivery_days` | double |
| 20 | `delay_days` | integer |
| 21 | `is_late` | boolean |
| 22 | `has_timestamp_issue` | boolean |
| 23 | `currency` | varchar |
| 24 | `n_lines` | integer |
| 25 | `n_units` | integer |
| 26 | `n_products` | integer |
| 27 | `n_sellers` | integer |
| 28 | `items_value_local` | decimal(14,2) |
| 29 | `freight_value_local` | decimal(14,2) |
| 30 | `discount_local` | decimal(14,2) |
| 31 | `order_value_local` | decimal(14,2) |
| 32 | `fx_rate_to_usd` | decimal(18,12) |
| 33 | `items_value_usd` | decimal(14,2) |
| 34 | `freight_value_usd` | decimal(14,2) |
| 35 | `discount_usd` | decimal(14,2) |
| 36 | `order_value_usd` | decimal(14,2) |
| 37 | `payment_method` | varchar |
| 38 | `n_payments` | bigint |
| 39 | `payment_value_local` | decimal(38,2) |
| 40 | `payment_value_usd` | decimal(38,2) |
| 41 | `max_installments` | integer |
| 42 | `review_rating` | integer |
| 43 | `has_review_comment` | boolean |
| 44 | `n_reviews` | bigint |
| 45 | `has_dq_flags` | boolean |
| 46 | `is_synthetic` | boolean |
| 47 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.sales__product_monthly</code> (16 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `market` | varchar |
| 2 | `product_key` | varchar |
| 3 | `sale_month` | date |
| 4 | `title` | varchar |
| 5 | `main_image_url` | varchar |
| 6 | `category_l1` | varchar |
| 7 | `category_l2` | varchar |
| 8 | `currency` | varchar |
| 9 | `n_orders` | bigint |
| 10 | `n_units` | bigint |
| 11 | `items_value_local` | decimal(38,2) |
| 12 | `items_value_usd` | decimal(38,2) |
| 13 | `avg_unit_price_local` | decimal(14,2) |
| 14 | `n_sellers` | bigint |
| 15 | `return_rate` | double |
| 16 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.search__product_documents</code> (13 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `product_key` | varchar |
| 2 | `markets` | varchar |
| 3 | `title` | varchar |
| 4 | `brand` | varchar |
| 5 | `category_l1` | varchar |
| 6 | `category_l2` | varchar |
| 7 | `main_image_url` | varchar |
| 8 | `price_usd` | decimal(14,2) |
| 9 | `avg_rating` | double |
| 10 | `n_reviews` | bigint |
| 11 | `doc_text` | varchar |
| 12 | `doc_hash` | varchar |
| 13 | `_gold_ts` | timestamptz |

</details>

<details><summary><code>gold.search__support_kb</code> (6 cột)</summary>

| # | Cột | Kiểu |
|---:|---|---|
| 1 | `intent` | varchar |
| 2 | `intent_group` | varchar |
| 3 | `n_examples` | bigint |
| 4 | `question_examples` | array<varchar> |
| 5 | `answer_template` | varchar |
| 6 | `_gold_ts` | timestamptz |

</details>

