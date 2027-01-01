# Thiết kế hệ thống Lakehouse GlobalMart — tổng quan và chi tiết

> Tài liệu "như đang chạy" (as-built), chốt 24/12/2026 theo code ở `main` và số liệu đo trên server `friends-vm`.
> Mục đích: đọc một lượt là hiểu hệ thống gồm những gì, dữ liệu đi qua đâu, ai làm gì, khi nào chạy và xem ở đâu.
> Thiết kế dữ liệu gốc (đã chốt 05/12) nằm ở [data_flow/data_design/](../data_flow/data_design/README.md); bản này mô tả cái đã dựng.
> Thiết kế cơ sở dữ liệu (bảng, khoá, cột): [thiet-ke-csdl.md](thiet-ke-csdl.md).
> Đọc thêm: [kết nối giữa các thành phần](ket-noi-thanh-phan.md) · [giải thích dashboard](giai-thich-dashboard.md) · [tra cứu sự cố](tra-cuu-su-co.md) · [thuật ngữ](thuat-ngu.md).

**Mục lục**
1. [Bài toán](#1-bài-toán)
2. [Kiến trúc tổng quan](#2-kiến-trúc-tổng-quan)
3. [Thành phần và vai trò](#3-thành-phần-và-vai-trò)
4. [Dòng chảy dữ liệu đầu cuối](#4-dòng-chảy-dữ-liệu-đầu-cuối)
5. [Chi tiết từng chặng](#5-chi-tiết-từng-chặng)
6. [Điều phối: lịch và Asset](#6-điều-phối-lịch-và-asset)
7. [Chất lượng dữ liệu](#7-chất-lượng-dữ-liệu)
8. [Học máy](#8-học-máy)
9. [Phục vụ: dashboard, catalog, chatbot](#9-phục-vụ-dashboard-catalog-chatbot)
10. [Hiệu năng và giới hạn tài nguyên](#10-hiệu-năng-và-giới-hạn-tài-nguyên)
11. [Giám sát và vận hành](#11-giám-sát-và-vận-hành)
12. [Theo dấu một đơn hàng](#12-theo-dấu-một-đơn-hàng)
13. [Giới hạn đã biết](#13-giới-hạn-đã-biết)

---

## 1. Bài toán

**GlobalMart** là một sàn thương mại điện tử giả định lớn lên bằng mua lại. Mỗi thị trường chạy hệ thống riêng: khác schema, tiền tệ, múi giờ, ngôn ngữ. Lakehouse gom tất cả về **một mô hình chung** để trả lời câu hỏi cho cả tập đoàn: bán được bao nhiêu, khách đi qua phễu thế nào, khách nói gì, giao hàng có trễ không, dữ liệu có sạch không, và dự đoán/gợi ý gì.

| Thị trường | Hệ thống nguồn | Dữ liệu | Thời gian | Đặc điểm |
|---|---|---|---|---|
| BR Brazil | `olist` | Đơn thật Olist | 2016–2018 | BRL, review tiếng Bồ Đào Nha, trả góp |
| UK Anh | `uci_retail` | Hoá đơn thật UCI Online Retail II | 2009–2011 | GBP, hoá đơn huỷ là số âm, mã phí lẫn sản phẩm, không có danh mục |
| VN Việt Nam, US Mỹ | `shop` | **Generator** sinh đơn sống, catalog Amazon | từ 23/12/2026, liên tục | VND/USD, COD/ví, có lỗi dữ liệu cố ý chèn |

Ngoài giao dịch còn có: clickstream theo schema GA4 cho cả 4 thị trường (sinh), 4,6 triệu review Amazon, câu hỏi CSKH Bitext (27 intent), tỷ giá ECB.

Ba thị trường có khoảng thời gian **không chồng nhau**: đây là chủ ý (không dịch năm). Biểu đồ theo thời gian vì vậy có các cụm rời; so sánh thị trường bằng tỷ lệ hoặc lọc từng thị trường.

## 2. Kiến trúc tổng quan

Kiến trúc **medallion** (bronze → silver → gold) trên **Apache Iceberg**, chạy bằng Docker Compose trên một máy chủ (43 GB RAM).

```mermaid
flowchart LR
  subgraph SRC["Nguồn"]
    GEN["Generator<br/>(src-generator)"]
    SHOPDB[("Postgres<br/>src-shop-db")]
    OLDB[("Postgres<br/>src-olist-db")]
    KAF[["Kafka<br/>web.ga4.events<br/>shop.oms.order_status"]]
    LAND[/"S3 landing/<br/>ECB, UCI, Amazon,<br/>Bitext, ticket, manifest"/]
  end
  GEN -- đơn, khách, review --> SHOPDB
  GEN -- sự kiện --> KAF
  GEN -- ticket, manifest --> LAND

  NIFI["NiFi 2<br/>3 luồng"]
  OM["OpenMetadata<br/>tag Ingest.Daily / Hourly"]
  OM -. "bảng nào cần nạp" .-> NIFI
  SHOPDB & OLDB & KAF & LAND --> NIFI

  subgraph LH["Iceberg (Lakekeeper REST + S3 warehouse/)"]
    BR["bronze<br/>25 bảng, nguyên văn"]
    SV["silver<br/>ecom__* mô hình chung"]
    GD["gold<br/>theo chủ đề"]
  end
  NIFI --> BR
  BR -- "Spark (Airflow)" --> SV
  SV -- "dbt trên Trino (Airflow)" --> GD
  SV & GD -- "Spark ML" --> ML["mô hình<br/>S3 warehouse/models"]
  ML -- chấm điểm --> SV
  ML -- dự đoán, gợi ý --> GD

  GD --> SS["Superset<br/>8 dashboard"]
  GD --> OMC["OpenMetadata<br/>catalog + lineage"]
  GD --> CB["Chatbot<br/>(serving)"]
```

Ba nguyên tắc xuyên suốt:
1. **Bronze giữ nguyên nguồn** (mọi cột là chuỗi), chỉ thêm cột kỹ thuật. Có thể dựng lại silver bất cứ lúc nào từ bronze.
2. **Silver là "sự thật sạch" theo thực thể, cho cả 4 thị trường**: khoá có tiền tố nguồn, tiền local + USD, thời điểm UTC + ngày địa phương, danh mục chung, cờ chất lượng.
3. **Gold chỉ đọc silver**, tổ chức theo chủ đề nghiệp vụ, là thứ duy nhất dashboard và chatbot đọc.

**Ai tính gì:** Spark làm việc nặng và phức tạp (hợp nhất schema, JSON lồng, sessionize, ML). Trino làm SQL tổng hợp (dbt gold) và truy vấn tương tác (Superset).

## 3. Thành phần và vai trò

| Nhóm | Service | Vai trò | RAM giới hạn |
|---|---|---|---|
| Lưu trữ | `object-storage` (Silo, S3) | Bucket `landing` (file nguồn), `warehouse` (dữ liệu Iceberg + mô hình ML), `backup` | 1 GB |
| | `lakekeeper` | Iceberg REST catalog: biết bảng nào ở đâu, cấp quyền S3 tạm (STS) | 512 MB |
| | `postgres` 17 + pgvector | Metadata của Lakekeeper, Airflow, Superset, OpenMetadata, NiFi (`ingest_log`); DB nguồn `src-olist-db`, `src-shop-db`; DB `serving` (pgvector) | 2 GB |
| | `redis` | Cache Superset | 256 MB |
| Ingest | `kafka` (KRaft) + `kafka-ui` | Hàng đợi sự kiện, 72 giờ lưu | 1,5 GB |
| | `nifi` 2 | Nạp mọi nguồn vào bronze (3 luồng) | 3 GB |
| Tính toán | `spark-master`, `spark-worker`, `spark-history` | Spark 3.5 standalone; worker **3 core, 4 GB cho executor** | 5 GB (worker) |
| | `trino` 484 | SQL trên Iceberg; heap 8 GB, tối đa 3 GB/query | 10 GB |
| Điều phối | `airflow-*` 3.3 | Lịch, Asset, chạy Spark (spark-submit) và dbt; pool `spark` 2 slot, `trino` 1 slot | 3 GB (scheduler) |
| Catalog | `openmetadata` + `elasticsearch` | Danh mục dữ liệu, tag điều khiển nạp, lineage từ dbt | 2 GB + 2,5 GB |
| Phục vụ | `superset` 6.1 | Dashboard trên gold qua Trino | 1,5 GB |
| Giám sát | `prometheus`, `grafana`, `cadvisor`, `node-exporter`, `filebeat` | Metric container/JVM, log tập trung | ~2,3 GB |
| Nguồn | `src-generator` | Sinh dữ liệu VN/US sống (profile `sources`) | — |

Mọi container chung network `lakehouse`, gọi nhau bằng tên service. Cổng UI chỉ mở trên `127.0.0.1` của server; người dùng vào qua ssh tunnel ([huong-dan/truy-cap-giao-dien.md](huong-dan/truy-cap-giao-dien.md)).

## 4. Dòng chảy dữ liệu đầu cuối

```mermaid
sequenceDiagram
  autonumber
  participant G as Generator
  participant N as NiFi
  participant B as bronze
  participant A as Airflow
  participant S as silver (Spark)
  participant D as gold (dbt/Trino)
  participant M as ML (Spark)
  participant U as Superset
  G->>G: ghi đơn shop (Postgres), sự kiện (Kafka), ticket (landing)
  N->>B: Kafka: gom lô 5 phút · DB shop: phút 05 mỗi giờ · file: quét 5 phút
  N-->>A: phát Asset bronze (bảng file/DB)
  A->>S: shop :10 · events :25 · support :40 mỗi giờ; UCI/Amazon/tỷ giá theo Asset
  S-->>A: phát Asset silver
  A->>D: ecom__gold__chu_de (tự chạy khi silver đổi)
  A->>M: 04:50 UTC: học/chấm, ghi silver + gold
  M-->>A: Asset silver ⇒ gold chạy lại
  U->>D: truy vấn khi người dùng mở dashboard (cache 1 giờ)
```

Độ trễ điển hình của một đơn `shop` từ lúc generator ghi tới lúc hiện trên dashboard: **khoảng 1–2 giờ** (nạp DB phút 05 → silver phút 10 → gold ngay sau đó, vài phút). Sự kiện web: tối đa khoảng 1 giờ 30 (lô Kafka 5 phút, silver events phút 25).

## 5. Chi tiết từng chặng

### 5.1 Nguồn và generator

- **Olist** nằm trong Postgres `src-olist-db` (schema `olist`, 9 bảng), nạp nguyên một lần dưới dạng "DB nghiệp vụ".
- **UCI** là 25 file CSV theo tháng thả vào `landing/uci_retail/`.
- **Amazon** (review + metadata, 34 danh mục) và **Bitext** là file JSONL/CSV trong `landing/`.
- **Tỷ giá ECB**: file tải hằng ngày vào `landing/ecb/`; VND không có trong ECB nên lấy seed `ref__vnd_usd_monthly`.
- **Generator** (`data_flow/sources/generator/`) chế độ `live-shop` chạy liên tục cho VN và US: khoảng 15–20 sự kiện/giây, ~180 đơn/giờ (`scale: 0.3` từ 01/01/2027; cao điểm buổi tối gấp đôi). Nó ghi:
  - đơn/khách/review/trả hàng vào `src-shop-db` (schema `shop`, 6 bảng, cột `updated_at`),
  - sự kiện GA4 vào `web.ga4.events`, đổi trạng thái đơn vào `shop.oms.order_status`,
  - ticket CSKH và **manifest** (danh sách lỗi đã cố ý chèn, nhãn intent thật) vào `landing/` mỗi giờ.
- Chế độ `replay-olist`, `replay-uci` sinh clickstream cho BR/UK từ đơn thật (chạy một lần).
- Generator đọc catalog từ `bronze.amazon__*` qua Trino bằng user chỉ đọc. Khởi động lại: `docker start lakehouse-src-generator-1`.

### 5.2 Nạp bronze (NiFi)

| Luồng NiFi | Script dựng | Nguồn | Khi nào | Cách ghi |
|---|---|---|---|---|
| `bronze__file_landing` | `nifi_flows/file_landing.py` | ECB, UCI, Amazon, Bitext, ticket, manifest | Quét `landing` 5 phút/lần, chỉ file mới | Append, mỗi file một lô |
| `bronze__db_openmetadata` | `nifi_flows/om_db.py` | Bảng có tag `Ingest.Daily` (9 bảng Olist, FULL) hoặc `Ingest.Hourly` (6 bảng shop, INCREMENTAL theo `updated_at`) | Daily 03:30 UTC; Hourly phút 05 | FULL: thay lô; INCREMENTAL: append |
| `bronze__kafka_stream` | `nifi_flows/kafka_stream.py` | 2 topic Kafka | Liên tục, gom lô 5 phút | Append |

Điểm đặc biệt: **OpenMetadata điều khiển NiFi**. NiFi hỏi OpenMetadata "bảng nào có tag `Ingest.Daily`/`Ingest.Hourly`", đọc thuộc tính của bảng (chế độ nạp, cột tăng dần, bảng đích), rồi mới truy vấn DB nguồn. Muốn nạp thêm một bảng thì gắn tag trên OpenMetadata, không sửa NiFi.

Mỗi lần nạp ghi một dòng vào `nifi.ingest_log` (Postgres) và phát Asset `iceberg://lakehouse/bronze/<bảng>` cho Airflow (trừ 2 bảng Kafka, vì lô 5 phút quá dày; DAG silver của chúng chạy theo giờ).

### 5.3 Silver (Spark)

Mỗi nguồn một job Spark, tất cả dùng chung `spark_jobs/ecom_chung.py` (đọc lô bronze mới, ép kiểu, cờ chất lượng, MERGE, cách ly, đối soát).

| DAG | Job | Đọc bronze | Ghi silver | Kỹ thuật chính |
|---|---|---|---|---|
| `ecom__silver__ref` | `ecom_silver__ref.py` | `ecb__fx_daily` + seed | `ecom__fx_rates`, `ref__*`, `ecom__markets` | Lấp ngày nghỉ (carry-forward), đổi EUR-base sang USD-base |
| `ecom__p0__olist_batch` | `ecom_silver__olist.py` | 9 bảng `olist__*` | customers, sellers, products, orders, order_items, payments, reviews, geolocation, category_map | Khách theo `customer_unique_id`, as-of tỷ giá, giờ BR → UTC |
| `ecom__silver__uci` | `ecom_silver__uci.py` | `uci_retail__invoices` | orders, order_items, returns, products, customers, category_map | Tách hoá đơn huỷ `C…`, bỏ mã phí, khớp huỷ ↔ gốc, gán danh mục bằng luật từ khoá |
| `ecom__silver__amazon` | `ecom_silver__amazon.py` | `amazon__item_metadata`, `amazon__reviews` | products, reviews | Parse JSON lồng (features, categories, details) |
| `ecom__silver__shop` | `ecom_silver__shop.py` | 7 bảng `shop__*` | customers, orders, order_items, payments, returns, reviews, order_status_history, sellers | Priority rule nhiều phiên bản một đơn (`updated_at`), lịch sử trạng thái |
| `ecom__silver__events` | `ecom_silver__events.py` | `web__ga4_events` | events, event_items, event_receipts, sessions | Explode `items`, khử trùng `event_id`, **sessionize** (nghỉ 30 phút), tính lại 3 ngày gần nhất cho sự kiện đến trễ |
| `ecom__silver__support` | `ecom_silver__support.py` | `support__tickets`, `bitext__corpus`, `generator__manifest` | support_tickets, support_kb, generator_runs, generator_injected, generator_ticket_labels | Gắn ticket với đơn, nhãn thật để chấm M2 |

Mọi bảng silver ghi bằng **MERGE theo khoá** (chạy lại cho cùng kết quả). Job nhớ lô đã xử lý trong `silver._checkpoint`. Dòng hỏng không vào bảng chính mà vào `silver.ecom__rejected` kèm mã luật.

### 5.4 Gold (dbt trên Trino)

DAG `ecom__gold__chu_de` chạy **khi bất kỳ bảng silver chính nào đổi** (Asset), `max_active_runs = 1`. Ba task nối tiếp:

1. `dbt_nang`: 2 model nặng (`cx__review_sentiment`, `ml__review_training`, 4–5 triệu dòng có text) và model phụ thuộc, **1 luồng**, incremental MERGE. Nếu MERGE vượt giới hạn bộ nhớ Trino (silver đổi hàng loạt) thì tự chạy lại bằng `--full-refresh`.
2. `dbt_gold`: mọi chủ đề còn lại (sales, ops, funnel, journey, cx, search, ml, reco, dq), 2 luồng, kèm test dbt. Test lỗi thì dừng, không ghi đè bảng cũ.
3. `check_gold`: số đơn hợp lệ ở silver khớp tổng `n_orders` ở `gold.sales__daily` (có dung sai cho đơn đến giữa chừng).

Cả hai task dbt dùng pool `trino` 1 slot: không bao giờ có 2 lượt dbt cùng lúc. Danh sách bảng gold theo chủ đề: [thiet-ke-csdl.md §6](thiet-ke-csdl.md#6-gold).

### 5.5 Học máy (Spark ML)

Xem [§8](#8-học-máy).

## 6. Điều phối: lịch và Asset

```mermaid
flowchart LR
  subgraph NIFI[NiFi]
    F[file 5'] --> A1((Asset bronze))
    D[DB Daily 03:30 / Hourly :05] --> A1
    K[Kafka lô 5']
  end
  A1 --> SR[silver ref / uci / amazon]
  T1[":10 mỗi giờ"] --> SS[silver shop]
  T2[":25 mỗi giờ"] --> SE[silver events]
  T3[":40 mỗi giờ"] --> SU[silver support]
  SR & SS & SE & SU --> A2((Asset silver))
  T4["04:50 UTC"] --> ML[ml mô hình]
  ML --> A2
  A2 --> GG[gold chủ đề]
```

| DAG | Kích hoạt | Ghi chú |
|---|---|---|
| `ecom__silver__shop` | `10 * * * *` | sau lượt nạp Hourly phút 05 |
| `ecom__silver__events` | `25 * * * *` | |
| `ecom__silver__support` | `40 * * * *` | |
| `ecom__silver__ref`, `__uci`, `__amazon` | Asset bronze | khi NiFi nạp file mới |
| `ecom__p0__olist_batch` | tay | Olist là lịch sử, nạp một lần; có dbt riêng cho sales/ops |
| `ecom__gold__chu_de` | Asset silver | gộp nhiều sự kiện vào lượt kế tiếp |
| `ecom__ml__mo_hinh` | `50 4 * * *` (11:50 giờ VN) | conf `huan_luyen`, `cham_lai` |
| `infra__iceberg__bao_tri` | `0 2 * * *` | xoá sự kiện sống VN/US > 14 ngày, gộp file nhỏ, xoá snapshot > 1 ngày (giữ tối thiểu 10), xoá file mồ côi |
| `infra__dbt__openmetadata` | `45 2 * * *` | đẩy mô tả + lineage dbt lên OpenMetadata |
| `infra__smoke__lakehouse` | tay | bài kiểm thông suốt hạ tầng |

Giờ trên server là UTC. Giờ Việt Nam = UTC + 7.

## 7. Chất lượng dữ liệu

Chi tiết luật: [data_design/04](../data_flow/data_design/04-chat-luong-du-lieu.md). Ba mức xử lý:

| Mức | Làm gì | Ở đâu |
|---|---|---|
| P1 chặn | Dòng không dùng được (khoá rỗng, kiểu sai không ép được) | `silver.ecom__rejected` + mã luật |
| P2 sửa | Sai nhưng sửa được theo quy tắc | Sửa, ghi mã vào cột `dq_flags` |
| P3 cảnh báo | Bất thường, không chắc sai | Giữ nguyên, ghi `dq_flags` |

Khoảng 60 luật, mã theo nhóm: `R-ALL` (chung), `R-ORD`, `R-ITM`, `R-PAY`, `R-PRD`, `R-META`, `R-REV`, `R-EVT`, `R-SES`, `R-OSE`, `R-SHP`, `R-TKT`, `R-UCI`; priority rule `PR-xx` chọn bản ghi khi trùng.

Ba lớp kiểm:
1. **Trong job silver**: mỗi lô tự đối soát `bronze = silver + rejected`.
2. **Test dbt ở gold** (unique, not_null, accepted_values, quan hệ).
3. **Bảng `gold.dq__*`**: luật theo ngày (`dq__daily`), đối soát chéo (`dq__reconciliation`: sự kiện purchase có đơn, `order_value_usd = local × tỷ giá`, trạng thái cuối khớp lịch sử), độ tươi (`dq__freshness`), và **lỗi generator chèn ↔ lỗi hệ thống bắt được** (`dq__injected_vs_detected`), đối chiếu với manifest.

## 8. Học máy

Job duy nhất `spark_jobs/ecom_ml.py`, DAG `ecom__ml__mo_hinh`. Mô hình lưu ở `s3://warehouse/models/<tên>/<phiên bản>/`; mỗi lần học ghi một dòng `gold.ml__model_runs` (chỉ số, `is_active`).

| Mã | Bài toán | Học từ | Kết quả ghi vào | Chất lượng (24/12) | Học lại |
|---|---|---|---|---|---|
| M1 `m1-lr` | Cảm xúc review 3 lớp | `gold.ml__review_training` (review Amazon, nhãn từ số sao) | `silver.ecom__reviews.sentiment_*` (tiếng Anh), cảm xúc ticket | F1 macro 0,766 | không tự học (dữ liệu tĩnh) |
| M2 `m2-lr` | Intent ticket 27 lớp | `gold.ml__ticket_training` (Bitext) | `silver.ecom__support_tickets.intent_*` | 0,99 trên Bitext; 94–97 % trên ticket sống | không tự học |
| M3 `m3-lr` | Danh mục từ tên sản phẩm | `gold.ml__category_training` | **không áp** (lệch miền với UCI) | 0,768 trên Amazon | không tự học |
| M4 `m4-lda` | Chủ đề phàn nàn | review 1–2 sao, 10 danh mục | `gold.cx__complaint_topics` | 5 chủ đề/danh mục | không tự học |
| M5 `m5-gbt` | Phiên có mua không | `gold.ml__session_features` | `gold.ml__session_purchase_scores`, `ml__m5_feature_importance` | AUC 0,976, AUC-PR 0,58 (gốc 2,1 %) | 7 ngày |
| M6 `m6-als` | Gợi ý sản phẩm | `gold.reco__interactions` | `gold.reco__user_top_n`, `reco__item_similar` | precision@10 0,078 (gợi ý bán chạy: 0,025) | mỗi lượt |
| `lexicon-pt-v1` | Cảm xúc review tiếng Bồ Đào Nha | luật | `silver.ecom__reviews` (Olist) | — | — |

Vòng lặp: gold `ml__*` → học → chấm vào silver → silver đổi → gold (`cx__*`) cập nhật. Review chỉ được chấm khi **chưa có điểm M1**; chấm lại toàn bộ là việc nặng (Spark hơn 1 giờ), chỉ làm khi bật `cham_lai`.

Ràng buộc kỹ thuật: Python của executor Spark (3.10) khác driver trong Airflow (3.12), nên **không dùng UDF Python hay RDD Python**; mọi thứ viết bằng DataFrame/ML API chạy trên JVM.

## 9. Phục vụ: dashboard, catalog, chatbot

**Superset**: 8 dashboard, 80 chart, dựng bằng script `infra/superset/dashboards/tao_dashboard.py` (`make superset-dashboards`, tự kiểm mọi chart).

| Dashboard | Câu hỏi trả lời |
|---|---|
| 1. Tổng quan | Doanh thu USD, số đơn, AOV, % giao trễ theo thị trường và tháng |
| 2. Bán hàng theo thị trường | Đơn theo tuần, khách mới, top sản phẩm/người bán |
| 3. Phễu và tìm kiếm | 6 bước phễu, tỷ lệ chuyển đổi theo thiết bị/kênh, từ khoá không ra kết quả |
| 4. Hành trình khách | RFM, kênh chạm đầu, số ngày tới lần mua |
| 5. Tiếng nói khách hàng | Cảm xúc review, danh mục bị chê, chủ đề phàn nàn, ticket theo intent |
| 6. Giao hàng và trả hàng | Ngày giao, % trễ theo vùng, lý do trả |
| 7. Chất lượng dữ liệu | Độ tươi, đối soát, luật, lỗi chèn ↔ bắt được |
| 8. Mô hình ML | Tập huấn luyện, lần học, M5 điểm ↔ tỷ lệ mua thật, M6 gợi ý |

**OpenMetadata**: danh mục mọi bảng bronze/silver/gold, mô tả và lineage lấy từ dbt (DAG `infra__dbt__openmetadata`), và tag điều khiển nạp (§5.2).

**Chatbot / serving** (xuan_kien): chỉ đọc `gold` qua user `serving_user`; `gold.search__product_documents` và `search__support_kb` là đầu vào nhúng vector vào DB `serving` (pgvector).

## 10. Hiệu năng và giới hạn tài nguyên

Máy chủ 43 GB RAM, tổng giới hạn container khoảng 39 GB. Điểm nghẽn thực tế:

| Thành phần | Giới hạn | Bài học |
|---|---|---|
| Trino | heap 8 GB, `query.max-memory` 3 GB/query (từ 01/01/2027; trước 6 GB / 2 GB) | 23/12 Trino chết vì **hết heap** khi 2 model review 4,6 triệu dòng chạy song song (3 GB rồi 4,9 GB trên heap 4 GB). Sửa: heap 6 GB, model nặng chạy 1 luồng trước, pool `trino` 1 slot. Đo lại: cả gold tối đa 3,75 GB; 80 chart Superset 3,3 GB. 24/12 lỗi vượt 2 GB/query chỉ huỷ query đó, Trino vẫn sống. 26/12–01/01 `dq__injected_vs_detected` vượt 2 GB mọi lượt vì bảng sự kiện tăng lên 29 triệu dòng: viết lại (lọc trước, đỉnh 458 MB). |
| Spark worker | 3 core, 4 GB | Hai job cùng lúc thì job sau phải chờ core. Pool `spark` 2 slot. Job ML dùng 2 core, 3 GB executor. |
| Kafka → bronze | lô 5 phút | Sinh nhiều file nhỏ ⇒ bảo trì 02:00 gộp file. |
| Khối lượng dữ liệu | generator `scale: 0.3` (~0,9 triệu sự kiện/ngày); giữ sự kiện sống VN/US 14 ngày | Trước 01/01/2027 generator chạy `scale: 1` (~3 triệu sự kiện/ngày, 5,3 → 29 triệu dòng trong 8 ngày) và DAG bảo trì bị pause từ đầu. Nay DAG bảo trì xoá sự kiện VN/US cũ hơn 14 ngày (bronze `web__ga4_events`, silver events/event_items/event_receipts/sessions) trước khi gộp file. |
| Lịch máy | tắt 16:00–01:00 UTC mỗi ngày | Máy ảo tắt theo lịch 23:00–08:00 giờ VN; mọi lịch Airflow nằm trong 01:00–16:00 UTC. |

Theo dõi heap Trino: metric `JMX_java_lang_TYPE_Memory_ATTRIBUTE_HeapMemoryUsage_used` trên Prometheus/Grafana. Chi tiết sự cố: [huong-dan/thong-luong-silver-gold.md §5](huong-dan/thong-luong-silver-gold.md).

## 11. Giám sát và vận hành

| Cần xem | Ở đâu |
|---|---|
| DAG chạy/lỗi, log task | Airflow UI; log cũng ở `/opt/airflow/logs` trong container |
| Lần nạp bronze | `nifi.ingest_log` (Postgres), hoặc catalog Trino `ops` |
| Job Spark đang chạy | Spark UI cổng 4040+ (driver chạy trong `airflow-scheduler`), Spark History |
| RAM/CPU container, heap JVM | Grafana (Prometheus + cAdvisor) |
| Log mọi container | Grafana → Elasticsearch (Filebeat) |
| Dữ liệu có tươi không | Dashboard 7, bảng `gold.dq__freshness` |

Lệnh hay dùng (trên server, root, `/opt/lakehouse`):

```bash
docker compose ps                                                     # trạng thái
AF="docker compose exec -T airflow-apiserver airflow"
$AF dags list-runs ecom__gold__chu_de -o plain | head                 # lượt chạy gần nhất
$AF dags trigger ecom__ml__mo_hinh                                    # chạy tay
docker compose exec -T airflow-dag-processor airflow dags reserialize # sau khi thêm file DAG
make superset-dashboards                                              # dựng lại dashboard
docker start lakehouse-src-generator-1                                # bật generator
```

Hướng dẫn chi tiết: [huong-dan/van-hanh.md](huong-dan/van-hanh.md), [huong-dan/trien-khai-server.md](huong-dan/trien-khai-server.md).

## 12. Theo dấu một đơn hàng

Một khách ở Hà Nội mua 2 món trên `shop` lúc 20:14 giờ VN (13:14 UTC):

| Bước | Thời điểm (UTC) | Chuyện gì xảy ra | Dữ liệu |
|---|---|---|---|
| 1 | 13:0x–13:14 | Khách lướt web: `session_start`, `view_item`, `search`, `add_to_cart`, `begin_checkout`, `purchase` | Kafka `web.ga4.events` |
| 2 | 13:14 | Generator ghi đơn | `src-shop-db.shop.orders` + `order_lines`, `updated_at` = 13:14 |
| 3 | 13:15–13:20 | NiFi gom lô Kafka 5 phút | `bronze.web__ga4_events` |
| 4 | 14:05 | NiFi Hourly đọc dòng `updated_at` mới | `bronze.shop__orders`, `shop__order_lines` |
| 5 | 14:10 | Silver shop: khoá `shop:VN-…`, đổi 20:14 VN → UTC, `purchase_date_local` = ngày VN, quy đổi VND → USD theo tỷ giá ngày đó, kiểm luật | `silver.ecom__orders`, `ecom__order_items`, `ecom__payments` |
| 6 | 14:25 | Silver events: ghép phiên, phiên này `converted = true`, `order_key` trỏ về đơn | `silver.ecom__sessions`, `ecom__events` |
| 7 | ~14:1x–14:3x | Gold chạy theo Asset | `gold.sales__orders_wide`, `sales__daily`, `funnel__daily`, `journey__*` |
| 8 | 04:50 hôm sau | ML: M5 chấm phiên, M6 thêm tương tác vào gợi ý | `gold.ml__session_purchase_scores`, `reco__user_top_n` |
| 9 | sau đó | Đơn đổi trạng thái (giao, trả), khách viết review/ticket | `ecom__order_status_history`, `ecom__reviews` (M1 chấm cảm xúc), `ecom__support_tickets` (M2 chấm intent) |

## 13. Giới hạn đã biết

- M3 không áp được cho UCI vì lệch miền; 784 / 5.070 sản phẩm UCI vẫn `unknown` sau luật từ khoá.
- Xác suất M5 cao hơn thực tế (học trên tập giảm mẫu): dùng để xếp hạng, không đọc như tỷ lệ.
- Sản phẩm Olist không có tên (nguồn chỉ có mã), dashboard hiện "Olist <danh mục> #<mã>".
- Ticket bị chấm lại M2 mỗi lượt ML (khoảng 1 nghìn dòng, nhẹ): có vẻ job silver support ghi đè cột intent, chưa kiểm.
- Một máy chủ, không HA; Spark chỉ 3 core nên các job silver xếp hàng nhau.
- Bảo trì xoá snapshot Iceberg cũ hơn 1 ngày (giữ tối thiểu 10 snapshot gần nhất): time travel chỉ khoảng 1 ngày. Lý do: đĩa máy chủ có hạn; với 7 ngày, file cũ sau rewrite còn bị giữ nên dung lượng tạm nhân đôi (01/01: đĩa 88 % → 96 %).
- Sự kiện web/phiên VN/US chỉ giữ 14 ngày; `dq__injected_vs_detected` chỉ xét lượt sinh 14 ngày gần nhất.
