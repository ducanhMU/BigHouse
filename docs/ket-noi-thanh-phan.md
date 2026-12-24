# Các thành phần kết nối và làm việc với nhau thế nào

> Ai gọi ai, qua cổng nào, bằng tài khoản gì, để làm gì; và một lần ghi/đọc bảng Iceberg diễn ra ra sao bên trong.
> Chốt theo cấu hình ở `main` ngày 24/12/2026. Kiến trúc tổng: [thiet-ke-he-thong.md](thiet-ke-he-thong.md).
> Mật khẩu và secret **không** ghi ở đây; tất cả nằm trong `.env` và `secrets/` trên server (sinh bằng `make env`, không commit).

## 1. Mạng

- Mọi container nằm trong một Docker network `lakehouse` và gọi nhau bằng **tên service** (`trino`, `lakekeeper`, `postgres`, `object-storage`, `kafka`…). Không ai gọi IP.
- Từ bên ngoài server chỉ vào được qua **ssh tunnel**: cổng UI chỉ bind `127.0.0.1` của server. Riêng Kafka `9094` dành cho producer ngoài Docker.
- Bên trong network, Trino có 2 cổng: `8080` (HTTP, Web UI) và `8443` (HTTPS chứng chỉ tự ký). **Mọi client có mật khẩu đi 8443**, vì client Python của Trino chỉ gửi mật khẩu qua HTTPS.

## 2. Sơ đồ kết nối

```mermaid
flowchart LR
  subgraph SRC[Nguồn]
    GEN[src-generator]
  end
  subgraph ING[Ingest]
    KF[kafka :9092]
    NF[nifi]
  end
  subgraph CAT[Catalog]
    LK[lakekeeper :8181]
    OM[openmetadata :8585]
    ES[elasticsearch]
  end
  subgraph STO[Lưu trữ]
    S3[(object-storage :9000)]
    PG[(postgres :5432)]
    RD[(redis)]
  end
  subgraph CMP[Tính toán]
    SPM[spark-master :7077]
    SPW[spark-worker]
    TR[trino :8443]
  end
  AF[airflow scheduler / apiserver :8080]
  SS[superset :8088]
  MON[prometheus / grafana / filebeat]

  GEN -->|"sự kiện"| KF
  GEN -->|"đơn (shop_app)"| PG
  GEN -->|"ticket, manifest (generator)"| S3
  GEN -->|"đọc catalog (generator, ro)"| TR

  NF -->|"consume"| KF
  NF -->|"JDBC đọc src-*-db; ghi ingest_log"| PG
  NF -->|"đọc landing (nifi, ro)"| S3
  NF -->|"REST: hỏi bảng có tag"| OM
  NF -->|"Iceberg REST + vended creds"| LK
  NF -->|"ghi Parquet bronze"| S3
  NF -->|"API: phát Asset event"| AF

  AF -->|"spark-submit"| SPM
  SPM --> SPW
  SPW & AF -->|"Iceberg REST"| LK
  SPW & AF -->|"Parquet (vended / spark)"| S3
  AF -->|"dbt, SQL check (etl)"| TR
  AF -->|"metadata"| PG

  TR -->|"Iceberg REST"| LK
  TR -->|"Parquet (vended)"| S3
  TR -->|"catalog ops (trino_ops)"| PG
  LK -->|"metadata catalog"| PG
  LK -->|"STS cấp quyền tạm"| S3

  SS -->|"SQL (superset, ro)"| TR
  SS --> PG
  SS --> RD
  OM -->|"quét metadata (openmetadata, ro)"| TR
  OM --> PG
  OM --> ES
  MON -.->|"scrape / thu log"| TR & AF & SPM & LK & S3
```

## 3. Bảng kết nối

| Từ | Đến | Giao thức · cổng | Tài khoản | Để làm gì |
|---|---|---|---|---|
| Generator | Kafka | Kafka · 9092 | — (PLAINTEXT) | gửi `web.ga4.events`, `shop.oms.order_status` |
| Generator | Postgres `src-shop-db` | PG · 5432 | `shop_app` | ghi đơn, khách, review, trả hàng |
| Generator | S3 `landing/` | S3 · 9000 | `generator` (policy `generator-rw`) | ticket, manifest |
| Generator | Trino | HTTPS · 8443 | `generator` (chỉ đọc `iceberg`) | đọc catalog Amazon, Bitext ở bronze |
| NiFi | Kafka | Kafka · 9092 | — | đọc 2 topic |
| NiFi | Postgres `src-olist-db`, `src-shop-db` | JDBC · 5432 | user nguồn chỉ đọc | truy vấn bảng cần nạp |
| NiFi | Postgres `nifi` | JDBC · 5432 | `nifi` | `ingest_log`, `ingest_checkpoint` |
| NiFi | OpenMetadata | HTTP · 8585 | bot token chỉ đọc | hỏi bảng nào có tag `Ingest.Daily`/`Hourly` |
| NiFi | S3 `landing/` | S3 · 9000 | `nifi` (policy `landing-ro`) | đọc file nguồn |
| NiFi | Lakekeeper | HTTP · 8181 | — (gđ 1 không xác thực) | load/commit bảng bronze |
| NiFi | S3 `warehouse/` | S3 · 9000 | **vended credentials** do Lakekeeper cấp | ghi file Parquet bronze |
| NiFi | Airflow API | HTTP · 8080 | user Airflow `nifi` → token JWT (`/auth/token`) | phát Asset event `iceberg://lakehouse/bronze/<bảng>` |
| Airflow | Spark master | Spark · 7077 | — | `spark-submit` (connection `spark_default`) |
| Airflow (driver Spark) | Lakekeeper, S3 | HTTP 8181, S3 9000 | `spark` (S3) + vended | driver chạy **trong container scheduler** |
| Spark worker | Lakekeeper, S3 | HTTP 8181, S3 9000 | `spark` (policy `spark-rw`) + vended | executor đọc/ghi Parquet |
| Airflow | Trino | HTTPS · 8443 | `etl` | dbt gold (BashOperator), `SQLCheckOperator` (connection `trino_default`) |
| Airflow | Postgres `airflow` | PG · 5432 | `airflow` | metadata DAG |
| Trino | Lakekeeper | HTTP · 8181 | — | catalog `iceberg` (REST) |
| Trino | S3 `warehouse/` | S3 · 9000 | vended credentials | đọc/ghi Parquet |
| Trino | Postgres `nifi` | JDBC · 5432 | `trino_ops` (chỉ đọc) | catalog `ops` (sổ nạp cho chatbot vận hành) |
| Lakekeeper | Postgres `lakekeeper` | PG · 5432 | `lakekeeper` | lưu "bảng nào, metadata ở đâu" |
| Lakekeeper | S3 | S3 + STS · 9000 | `lakekeeper` (policy `lakekeeper-rw`) | cấp quyền tạm cho client theo bảng |
| Superset | Trino | HTTPS · 8443 | `superset` (chỉ đọc `iceberg`) | chạy query của chart |
| Superset | Postgres `superset`, Redis | 5432, 6379 | `superset` | metadata dashboard, cache |
| OpenMetadata | Trino | HTTPS · 8443 | `openmetadata` (chỉ đọc `iceberg`, `ops`) | quét bảng, cột |
| OpenMetadata | S3 `warehouse/dbt-artifacts/` | S3 · 9000 | `openmetadata` (policy `dbt-artifacts-ro`) | đọc `manifest.json`, `catalog.json` của dbt → mô tả + lineage |
| OpenMetadata | Postgres `openmetadata`, Elasticsearch | 5432, 9200 | `openmetadata` | lưu catalog, chỉ mục tìm kiếm |
| Chatbot (serving) | Trino | HTTPS · 8443 | `serving_user` (chỉ đọc `iceberg`), `serving_ops` (chỉ đọc `ops`) | trả lời câu hỏi từ gold |
| Chatbot | Postgres `serving` | PG · 5432 | `serving` | pgvector |
| Prometheus | Trino, Airflow (qua statsd-exporter), Spark, Lakekeeper, S3, cAdvisor, node | HTTP | — | metric |
| Filebeat | Docker log → Elasticsearch | — | — | log tập trung, xem trên Grafana |

## 4. Tài khoản và quyền

### 4.1 Trino (cửa chính vào dữ liệu)

Xác thực bằng file mật khẩu (`password.db`), phân quyền bằng `infra/trino/etc/rules.json`:

| User / nhóm | Catalog | Quyền | Dùng bởi |
|---|---|---|---|
| `admin` | mọi | toàn quyền | quản trị |
| `etl` | `iceberg`, `tpch` | toàn quyền, chủ mọi schema | Airflow (dbt, check) |
| nhóm `data_flow` (thu_hien, luu_ly) | `iceberg` toàn quyền, `ops` chỉ đọc | chủ schema `dev_*` | phát triển |
| nhóm `serving` (xuan_kien) | `iceberg` toàn quyền, `ops` chỉ đọc | chủ schema `dev_*` | phát triển chatbot |
| `superset` | `iceberg` | chỉ đọc | Superset |
| `openmetadata` | `iceberg`, `ops` | chỉ đọc | OpenMetadata |
| `serving_user`, `serving_ops` | `iceberg` / `ops` | chỉ đọc | chatbot chạy thật |
| `generator` | `iceberg` | chỉ đọc | generator |

Ngoài ra `config.properties` giới hạn mỗi query 2 GB bộ nhớ (`query.max-memory`, `query.max-memory-per-node`), heap tổng 6 GB. User `monitor` chỉ để Prometheus đọc metric.

### 4.2 Object storage (S3)

| User | Policy | Được làm |
|---|---|---|
| `lakekeeper` | `lakekeeper-rw` | toàn quyền `warehouse/`, cấp STS cho client |
| `spark` | `spark-rw` | đọc/ghi `warehouse/`, `spark-events/` (event log Spark) |
| `nifi` | `landing-ro` | chỉ đọc `landing/` |
| `generator` | `generator-rw` | ghi `landing/generator/`, `landing/support/` |
| `openmetadata` | `dbt-artifacts-ro` | đọc artifact dbt |
| `backup` | `backup-rw` | bucket `backup/` |

Bucket: `landing` (file nguồn), `warehouse` (Iceberg + `models/` của ML), `spark-events` (lịch sử Spark, giữ 14 ngày), `backup`.

### 4.3 PostgreSQL

Mỗi ứng dụng một DB và một role cùng tên (`lakekeeper`, `airflow`, `superset`, `openmetadata`, `om_airflow`, `nifi`, `serving`), giới hạn số kết nối riêng. DB nguồn `src-olist-db`, `src-shop-db` có user ghi (`shop_app`) và user chỉ đọc cho NiFi.

## 5. Một lần ghi bảng Iceberg diễn ra thế nào

Ví dụ job Spark MERGE vào `silver.ecom__orders`:

```mermaid
sequenceDiagram
  autonumber
  participant J as Spark (driver + executor)
  participant L as Lakekeeper
  participant P as Postgres lakekeeper
  participant S as S3 warehouse
  J->>L: loadTable silver.ecom__orders (header X-Iceberg-Access-Delegation: vended-credentials)
  L->>P: đọc con trỏ metadata hiện tại
  L->>S: STS: xin quyền tạm chỉ cho thư mục của bảng
  L-->>J: metadata.json hiện tại + credential tạm
  J->>S: đọc manifest, đọc file Parquet cần MERGE
  J->>S: ghi file Parquet mới + manifest mới + metadata.json mới
  J->>L: commit (snapshot cũ → snapshot mới)
  L->>P: đổi con trỏ nếu snapshot cũ vẫn là hiện tại (optimistic)
  L-->>J: OK, hoặc xung đột ⇒ Spark tự thử lại
```

Hệ quả cần biết:
- **Commit là nguyên tử**: người đọc thấy bảng cũ hoặc bảng mới, không bao giờ thấy nửa chừng.
- Hai người ghi cùng bảng cùng lúc: một bên phải thử lại; MERGE copy-on-write với nguồn không tất định (UDF mô hình, `current_timestamp()`) sẽ bị Iceberg từ chối ⇒ job ML ghi ra bảng tạm trước rồi mới MERGE.
- Mỗi commit sinh một **snapshot**; bảo trì 02:00 xoá snapshot cũ hơn 7 ngày và gộp file nhỏ.
- Mất DB `lakekeeper` là mất con trỏ tới mọi bảng dù file Parquet còn nguyên ⇒ đó là thứ phải sao lưu trước tiên.

Một lần đọc từ Trino giống bước 1–4 rồi chỉ đọc file; Trino tự bỏ qua file không chứa dữ liệu cần (nhờ phân vùng và thống kê min/max trong manifest).

## 6. Các vòng phối hợp chính

### 6.1 NiFi ↔ OpenMetadata ↔ Airflow (nạp DB)

```mermaid
sequenceDiagram
  participant T as NiFi timer (03:30 / :05)
  participant O as OpenMetadata
  participant D as DB nguồn
  participant I as Iceberg bronze
  participant N as Postgres nifi
  participant A as Airflow
  T->>O: bảng nào có tag Ingest.Hourly? (kèm ingest_mode, increment_column, target_table)
  O-->>T: danh sách bảng
  loop mỗi bảng
    T->>N: đọc checkpoint (updated_at lớn nhất đã nạp)
    T->>D: SELECT ... WHERE updated_at > checkpoint AND updated_at < now() - 5 phút
    T->>I: ghi Parquet, commit (FULL: thay lô cũ)
    T->>N: ghi ingest_log + checkpoint (một giao dịch)
    T->>A: phát Asset event iceberg://lakehouse/bronze/<bảng>
  end
```

Lùi 5 phút vì `updated_at` đặt lúc ghi nhưng dòng chỉ thấy được lúc COMMIT; không lùi thì có thể bỏ sót dòng.

### 6.2 Airflow ↔ Spark (silver, ML)

- `SparkSubmitOperator` chạy `spark-submit` **chế độ client**: driver Python chạy ngay trong container `airflow-scheduler` (vì vậy Spark UI của job ở cổng 4040+ của scheduler), executor chạy trên `spark-worker`.
- Code job ở `/opt/airflow/spark_jobs` (mount từ `data_flow/lakehouse/spark_jobs`), gửi kèm `ecom_chung.py`.
- Python driver 3.12 ≠ executor 3.10 ⇒ chỉ dùng API DataFrame/ML chạy trên JVM, không UDF Python.
- Pool Airflow `spark` 2 slot, nhưng worker chỉ 3 core: job thứ hai thường ở trạng thái WAITING tới khi có core.

### 6.3 Airflow ↔ dbt ↔ Trino (gold)

- Task gold là `BashOperator` chạy `/opt/dbt-venv/bin/dbt build`, project ở `$DBT_PROJECT_DIR`, profile `prod` kết nối Trino 8443 user `etl`, 2 luồng.
- dbt chuyển mỗi model thành `CREATE TABLE AS` (model `table`) hoặc `MERGE` (model `incremental`) chạy trên Trino; Trino đọc/ghi Iceberg như §5.
- Pool `trino` 1 slot bảo đảm chỉ một lượt dbt chạy một lúc.
- Lineage: DAG `infra__dbt__openmetadata` (02:45 UTC) chạy `dbt docs generate`, chép `manifest.json` + `catalog.json` lên `s3://warehouse/dbt-artifacts/`; pipeline `lakehouse_trino_dbt` của OpenMetadata (03:20 UTC) đọc về và cập nhật catalog.

### 6.4 Asset: silver/gold tự nối nhau

DAG silver khai `outlets=[Asset("iceberg://lakehouse/silver/<bảng>")]`; chạy xong, Airflow ghi Asset event. DAG gold khai `schedule = Asset(...) | Asset(...) | …` nên tự chạy khi **bất kỳ** bảng silver nào trong danh sách đổi. Nhiều event đến khi gold đang chạy được gộp vào lượt kế tiếp (`max_active_runs = 1`).

### 6.5 Superset ↔ Trino

Superset lưu kết nối `trino://superset@trino:8443/iceberg`. Chart = query SQL sinh từ dataset (bảng gold hoặc dataset ảo SQL) + bộ lọc; kết quả cache trên Redis 1 giờ. Toàn bộ dashboard dựng bằng REST API của Superset (đăng nhập JWT + CSRF) trong `tao_dashboard.py`.

## 7. Giám sát nối vào đâu

| Nguồn metric | Cách lấy |
|---|---|
| Container (CPU, RAM, mạng) | cAdvisor |
| Máy chủ (đĩa, RAM, load) | node-exporter |
| Trino (heap JVM, query) | endpoint `/metrics` của chính Trino qua HTTPS 8443, user `monitor`; ví dụ metric `JMX_java_lang_TYPE_Memory_ATTRIBUTE_HeapMemoryUsage_used` |
| Airflow (task, DAG, pool) | StatsD → statsd-exporter |
| Spark master/worker/ứng dụng | endpoint Prometheus của Spark |
| Lakekeeper, object storage | endpoint metric riêng |
| Log mọi container | Filebeat → Elasticsearch, xem trên Grafana |

Kafka và NiFi chưa có job thu metric riêng; theo dõi qua cAdvisor (RAM/CPU) và `nifi.ingest_log`.

## 8. Thêm một thành phần mới thì nối thế nào

1. Khai service trong `infra/<tên>/compose.yml` (vào network `lakehouse`, có `mem_limit`), include vào `compose.yml` gốc.
2. Cần dữ liệu: tạo **user Trino riêng** trong `rules.json` với quyền tối thiểu (thường chỉ đọc `iceberg`), không dùng `admin`/`etl`.
3. Cần Postgres: thêm dòng vào `APPS` trong `infra/postgres/init/init.sh` (DB + role riêng).
4. Cần S3: thêm user + policy trong `infra/object-storage/init.sh`.
5. Secret mới: thêm vào `.env.example` và `infra/scripts/tao-env.sh`, không hardcode.
6. Metric: thêm `job_name` trong `infra/monitoring/prometheus/prometheus.yml`.

Hướng dẫn đầy đủ: [huong-dan/them-thanh-phan.md](huong-dan/them-thanh-phan.md).
