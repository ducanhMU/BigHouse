# Thiết kế hạ tầng core — giai đoạn 1

> **Mục tiêu:** dựng đủ các thành phần, nối chúng với nhau, **theo dõi được hiệu năng**, và chứng minh hệ thống **thông suốt** bằng một bài kiểm tự động. Sau đó team vào thiết kế và vận hành luồng dữ liệu trên nền này.
>
> **Ngoài phạm vi:** nguồn dữ liệu → Kafka (chốt sau buổi họp 01/12), luồng dữ liệu thật, mô hình dbt/job Spark thật, dashboard nghiệp vụ, chatbot.
>
> Các mục đánh dấu 🔧 là chỗ còn cần chốt.
>
> **Cập nhật 30/11/2026:** đã build và kiểm trên máy. Phiên bản chính xác ghim trong `.env.example`; cổng thực tế ở [infra/README.md](../infra/README.md). Khác so với bản thiết kế: Elasticsearch/Filebeat 9.3.8 (OM 2.1 yêu cầu), NiFi mở cổng 8444, Trino có thêm HTTPS 8443 (client Python chỉ gửi mật khẩu qua HTTPS), Kafka UI chỉ xem.

## 1. Tổng thể

```mermaid
flowchart TB
  subgraph HOST["Server nhóm · Docker Compose · network lakehouse · cổng chỉ bind 127.0.0.1"]
    subgraph STORE["Lưu trữ & catalog"]
      PG[("PostgreSQL 17<br/>+ pgvector")]
      RD[("Redis")]
      MN[("Object storage S3<br/>Silo · STS")]
      LK["Lakekeeper<br/>Iceberg REST"]
    end

    subgraph COMPUTE["Tính toán"]
      SP["Spark<br/>master + worker<br/>+ History Server"]
      TR["Trino"]
    end

    subgraph INGEST["Ingest"]
      KF["Kafka KRaft"]
      KUI["Kafka UI"]
      NF["NiFi 2.x"]
    end

    AF["Airflow 3<br/>+ dbt-trino + spark-submit"]
    SS["Superset"]

    subgraph CAT["Catalog"]
      ES[("Elasticsearch")]
      OM["OpenMetadata<br/>+ ingestion"]
    end

    subgraph OBS["Giám sát"]
      PR["Prometheus<br/>+ exporters"]
      GF["Grafana<br/>metrics + log"]
      FB["Filebeat"]
    end
  end

  LK --> PG
  LK -->|STS| MN
  SP --> LK
  TR --> LK
  NF --> KF
  NF --> LK
  NF --> PG
  AF -->|SparkSubmit| SP
  AF -->|dbt| TR
  AF --> PG
  SS --> TR
  SS --> PG
  SS --> RD
  OM --> PG
  OM --> ES
  OM -.->|quét| TR
  FB -->|log container| ES
  GF --> PR
  GF --> ES
  PR -.->|scrape| STORE
  PR -.-> COMPUTE
  PR -.-> INGEST
  PR -.-> AF
```

- **Một network `lakehouse`.** Các container gọi nhau bằng tên service (`postgres:5432`, `object-storage:9000`, `lakekeeper:8181`…).
- **Không có reverse proxy ở giai đoạn 1.** Mỗi UI mở một cổng riêng, **chỉ trên `127.0.0.1`** của server. Mọi người vào qua ssh tunnel với file `~/.ssh/config` mẫu (mục 4). Traefik và SSO để giai đoạn 2 ([QĐ-004](quyet-dinh/004-cong-giao-dien-reverse-proxy.md)).
- Spark và Trino chạy song song, chia vai theo loại tải ([QĐ-005](quyet-dinh/005-spark-va-trino-chia-vai.md)).

## 2. Danh sách dịch vụ

🔧 Phiên bản là **mục tiêu**. Tag chính xác sẽ kiểm ở bước B0 và ghim trong `.env`.

| Nhóm (profile) | Service | Image (mục tiêu) | Vai trò |
|---|---|---|---|
| **core** | `postgres` + job `pg-init` | `pgvector/pgvector:pg17` | DB dùng chung; init tạo DB/role/extension, chạy lại không tạo trùng |
| core | `redis` | `redis:7.4` | Cache Superset |
| core | `object-storage` + job `object-storage-init` | `pgsty/silo` (fork được duy trì của MinIO), dự phòng SeaweedFS — [QĐ-006](quyet-dinh/006-object-storage-silo.md) | S3 + STS; init tạo bucket/user/policy bằng `mc` |
| core | `lakekeeper` + job `lakekeeper-migrate`, `lakekeeper-init` | `quay.io/lakekeeper/catalog` | Iceberg REST; init bootstrap, warehouse, namespace |
| core | `trino` | `trinodb/trino` | Engine truy vấn |
| core | `spark-master`, `spark-worker`, `spark-history` | tự build `apache/spark:3.5.x` + Iceberg runtime 🔧 | Engine xử lý |
| **ingest** | `kafka` | `apache/kafka` 4.x | Broker KRaft 1 node |
| ingest | `kafka-ui` | `ghcr.io/kafbat/kafka-ui` | UI Kafka |
| ingest | `nifi` | `apache/nifi` 2.x (bản có `PutIcebergRecord`) | Ingest |
| **orchestration** | `airflow-init`, `airflow-apiserver`, `-scheduler`, `-dag-processor`, `-triggerer` | tự build `apache/airflow:3.x` + Java 17 + pyspark + dbt-trino | Điều phối |
| **bi** | `superset-init`, `superset` | tự build `apache/superset` + driver Trino | BI |
| **catalog** | `elasticsearch` + job `es-init` | `elasticsearch:9.3.8` (OM 2.1 dùng ES 9.3) | Search của OM + kho log |
| catalog | `openmetadata-migrate`, `openmetadata`, `openmetadata-ingestion`, job `-init`, `-register` | `openmetadata/server`, `openmetadata/ingestion` 2.1.1 | Catalog |
| **observability** | `prometheus`, `grafana` | `prom/prometheus` 3.x, `grafana/grafana` | Metrics, dashboard (cảnh báo để sau) |
| observability | `cadvisor`, `node-exporter`, `statsd-exporter` | | Thu metrics nền (container, máy chủ, Airflow). Exporter khác thêm sau theo hướng dẫn |
| observability | `filebeat` | `elastic/filebeat` (cùng bản ES) | Thu log container → ES |

`make up` bật **tất cả**. Profile chỉ dùng khi muốn chạy một phần, ví dụ thử trên laptop.

**Không có trong giai đoạn 1:** Traefik và SSO (sang giai đoạn 2), Kibana (Grafana đã xem được log trong ES).

## 3. Thứ tự khởi động

```mermaid
flowchart LR
  PG["postgres"] --> PGI["pg-init"]
  MN["object-storage"] --> MNI["object-storage-init"]
  PGI --> LKM["lakekeeper-migrate"] --> LK["lakekeeper"] --> LKI["lakekeeper-init"]
  MNI --> LKI
  LKI --> TR["trino"]
  LKI --> SPM["spark-master"] --> SPW["spark-worker"]
  MNI --> SPH["spark-history"]
  PGI --> AFI["airflow-init"] --> AF["airflow-*"]
  TR --> AF
  SPM --> AF
  PGI --> SSI["superset-init"] --> SS["superset"]
  TR --> SSI
  PGI --> NF["nifi"]
  KF["kafka"] --> NF
  LKI --> NF
  ES["elasticsearch"] --> ESI["es-init"]
  PGI --> OMM["openmetadata-migrate"]
  ESI --> OMM --> OM["openmetadata"] --> OMI["om-ingestion"]
  ESI --> FB["filebeat"]
  ESI --> GF["grafana"]
```

- Mọi service dài hạn đều có `healthcheck`.
- `depends_on` dùng `service_healthy` với service, `service_completed_successfully` với job init.

## 4. Cổng và cách truy cập

Mọi cổng đều bind `127.0.0.1` trên server:

| Cổng | Đích | Đăng nhập giai đoạn 1 |
|---|---|---|
| 5432 | PostgreSQL | user theo app (DBeaver, `psql`) |
| 9000 / 9001 | Object storage: S3 API / console | root storage |
| 8181 | Lakekeeper UI + API | không xác thực |
| 8080 | Trino UI + JDBC | user/mật khẩu Trino (mục 8) |
| 8090 / 18080 | Spark master UI / Spark History | — |
| 8081 | Airflow | admin trong `.env` |
| 8082 | Kafka UI | user/pass trong `.env` |
| 8444 | NiFi (HTTPS tự ký) — https://localhost:8444/nifi | single-user NiFi (8443 đã dành cho Trino HTTPS) |
| 8088 | Superset | admin trong `.env` |
| 8585 | OpenMetadata | admin OM |
| 8083 | Airflow của OM ingestion | admin trong `.env` |
| 3000 | Grafana | admin trong `.env` |
| 9090 | Prometheus | — |
| 9094 | Kafka listener EXTERNAL | 🔧 chốt sau họp (producer đặt ở đâu) |

Mẫu `~/.ssh/config` cho từng thành viên (repo có sẵn `scripts/ssh-config.example`):

```
Host lakehouse
  HostName <tên máy Tailscale của server>
  Port <cổng ssh>
  User <tài khoản của bạn>
  ProxyCommand openssl s_client -quiet -connect %h:%p -servername %h
  LocalForward 5432 localhost:5432
  LocalForward 8080 localhost:8080
  LocalForward 8081 localhost:8081
  # ... đủ các cổng ở bảng trên
```

Sau đó chỉ cần `ssh lakehouse` rồi mở `http://localhost:8081` (Airflow), `https://localhost:8443/nifi` (NiFi)…
Ai bị trùng cổng trên laptop thì tự đổi số bên trái của dòng `LocalForward` tương ứng.

## 5. PostgreSQL

`pg-init` chạy file SQL **idempotent** mỗi lần `up`. Không dùng `docker-entrypoint-initdb.d`, vì thư mục đó chỉ chạy khi volume còn trống, nên app thêm sau sẽ không được tạo.

| Database | Role (owner) | Extension | `CONNECTION LIMIT` | App |
|---|---|---|---|---|
| `lakekeeper` | `lakekeeper` | — | 50 | Lakekeeper |
| `airflow` | `airflow` | — | 100 | Airflow |
| `superset` | `superset` | — | 30 | Superset |
| `openmetadata` | `openmetadata` | `pgcrypto` 🔧 (theo bản OM) | 50 | OM server |
| `om_airflow` | `om_airflow` | — | 50 | OM ingestion |
| `nifi` | `nifi` | — | 30 | Checkpoint, nhật ký luồng |
| `serving` | `serving` | `vector` | 30 | Chatbot (tạo sẵn) |

- Superuser `postgres` chỉ dùng cho `pg-init`. App nào dùng user của app đó, mật khẩu riêng trong `.env`.
- Cấu hình: `max_connections = 500`, `shared_buffers = 512MB`, bật `pg_stat_statements` để soi câu lệnh chậm.

## 6. Object storage (Silo)

Silo là bản fork MinIO được cộng đồng duy trì: cùng API, cùng công cụ `mc`. Lý do chọn và phương án dự phòng: [QĐ-006](quyet-dinh/006-object-storage-silo.md).
Mọi service chỉ đọc storage qua biến chung `S3_ENDPOINT` (`http://object-storage:9000`), `S3_REGION`, `S3_PATH_STYLE=true`. Không service nào ghi cứng tên sản phẩm, nên đổi storage chỉ phải sửa `infra/object-storage/`.

| Bucket | Dùng cho |
|---|---|
| `warehouse` | Iceberg: mọi bảng bronze/silver/gold |
| `landing` | File thô: phương án dự phòng của QĐ-002, file tải lên |
| `spark-events` | Event log Spark cho History Server |
| `backup` | Dump PG, export flow NiFi |

| User | Quyền | Dùng bởi |
|---|---|---|
| `lakekeeper` | RW `warehouse` + `sts:AssumeRole` | Lakekeeper cấp credential tạm cho NiFi, Trino, Spark |
| `spark` | RW `spark-events`, `landing` (+ `warehouse` dự phòng) | Spark |
| `backup` | RW `backup` | Script sao lưu |

## 7. Lakekeeper + Iceberg

- `lakekeeper-init` làm:
  - bootstrap;
  - tạo warehouse `lakehouse`: S3 flavor `minio` (Silo tương thích), endpoint `${S3_ENDPOINT}`, path-style, **STS bật** (vended credentials);
  - tạo namespace `bronze`, `silver`, `gold`.
  Script kiểm trước khi tạo, nên chạy lại không lỗi.
- Giai đoạn 1 chưa bật xác thực (`allowall`), chỉ truy cập được qua network Docker và tunnel.
- `LAKEKEEPER__PG_ENCRYPTION_KEY` để trong `.env`. **Mất khoá này là mất warehouse**, nên phải sao lưu.

## 8. Trino — engine truy vấn

- 1 node (coordinator kiêm worker). `-Xmx6G`, `query.max-memory-per-node=2GB` (3G cũ hết heap khi dbt gold chạy 4 luồng), `cpus: 3`.
- Catalog:
  - `iceberg`: REST → `http://lakekeeper:8181/catalog`, warehouse `lakehouse`, vended credentials, `fs.native-s3.enabled`, endpoint `${S3_ENDPOINT}`, path-style.
  - `tpch`: dữ liệu mẫu cho bài kiểm.
  - `ops`: connector PostgreSQL, **chỉ đọc**, trỏ DB `nifi` (bảng `ingest_log`, checkpoint). Dashboard và agent vận hành của chatbot truy vấn tình trạng nạp qua đây.
- **Bật xác thực mật khẩu ngay từ B1** (file `password.db`). Lý do: không xác thực thì Trino tin mọi tên user client tự khai, nên tài khoản chỉ đọc của chatbot sẽ vô nghĩa; bật sau thì phải sửa mọi client.
  - Chỉ dùng trong network nội bộ, nên giai đoạn 1 cho phép mật khẩu qua HTTP (`http-server.authentication.allow-insecure-over-http=true`). TLS để giai đoạn 2.
  - Phân quyền bằng `rules.json` (file-based access control):

  | User | Dùng bởi | Quyền |
  |---|---|---|
  | `admin` | duc_anh | Toàn quyền |
  | `etl` | NiFi qua Lakekeeper, Airflow, dbt, Spark | Đọc/ghi `bronze`, `silver`, `gold` |
  | Tài khoản cá nhân | Thành viên | Đọc theo vai trò, ghi chỉ `dev_<tên>` ([quy tắc dùng chung §3](quy-tac-dung-chung.md)) |
  | `superset` | Superset | Chỉ đọc `silver`, `gold` |
  | `openmetadata` | OM ingestion | Chỉ đọc metadata |
  | `serving_ops` | Agent vận hành của chatbot | Chỉ `SELECT` catalog `ops` |
  | `serving_user` | Agent dữ liệu của chatbot (dự phòng sau Superset) | Chỉ `SELECT` `gold` |
  - Resource groups: `etl` ưu tiên cao nhất; mỗi người dùng tối đa 3 query chạy cùng lúc; tài khoản `serving_*` tối đa 5 query và có giới hạn bộ nhớ.
- Bật `/metrics` (OpenMetrics) cho Prometheus.

## 9. Spark — engine xử lý

- `spark-master` (512 MB), `spark-worker` (giới hạn 5 GB, `SPARK_WORKER_CORES=3`, `SPARK_WORKER_MEMORY=4g`), `spark-history` (512 MB). Cần thêm worker thì chạy `docker compose up --scale spark-worker=2`.
- Image tự build: `apache/spark:3.5.x` + `iceberg-spark-runtime-3.5` + `iceberg-aws-bundle`. Jar đóng sẵn trong image, không tải lúc chạy.
- `spark-defaults.conf`:
  - catalog `lakehouse` (`org.apache.iceberg.spark.SparkCatalog`, `type=rest`, uri Lakekeeper, warehouse `lakehouse`, vended credentials);
  - Iceberg SQL extensions (để chạy `MERGE INTO` và `CALL ... rewrite_data_files`);
  - `spark.eventLog.enabled=true` → `s3a://spark-events/`;
  - `spark.ui.prometheus.enabled=true` + `PrometheusServlet`.
- Airflow gửi job bằng `SparkSubmitOperator`, **client mode**:
  - driver chạy trong container Airflow, đặt `spark.driver.host` và cố định `spark.driver.port`, `spark.blockManager.port`;
  - Airflow pool `spark` = 2 slot.
- Code job đặt ở `data_flow/lakehouse/spark_jobs/`, mount vào Airflow. Mình cung cấp 2 job mẫu:
  - `smoke_bronze_to_silver.py`: đọc bronze, dedupe, `MERGE INTO` silver;
  - `iceberg_maintenance.py`: `rewrite_data_files`, `expire_snapshots`, `remove_orphan_files` cho mọi bảng.

## 10. Kafka

- KRaft 1 node, `apache/kafka` (không dùng Bitnami).
- Listener: `INTERNAL://kafka:9092` (các container), `CONTROLLER://:9093`, `EXTERNAL://${KAFKA_EXTERNAL_HOST}:9094` 🔧.
- Mặc định chống đầy đĩa:
  - `log.retention.hours=72`, `log.retention.bytes=1073741824` (1 GB mỗi partition);
  - `auto.create.topics.enable=false`;
  - `num.partitions=3`.
- Metrics: để sau (JMX exporter, `kafka-exporter` cho consumer lag), thêm theo hướng dẫn giám sát.

## 11. NiFi

- `apache/nifi` 2.x, single-user (mật khẩu ≥ 12 ký tự, trong `.env`), HTTPS tự ký ở `127.0.0.1:8443`.
- Heap `2g`, giới hạn container 3 GB, `cpus: 2`.
- Mỗi repo một named volume (không symlink): flowfile, content, provenance, database, state, conf, logs.
- `archive.max.retention.period=6 hours`, `archive.max.usage.percentage=20%`.
- Driver JDBC đặt trong volume `/opt/nifi/jdbc`, có sẵn driver PostgreSQL. Driver nguồn khác thêm sau họp.
- Core chỉ yêu cầu NiFi lên được và nối được tới Kafka, Lakekeeper, PG. POC `PutIcebergRecord` làm ở B1.

## 12. Airflow + dbt

- Image tự build từ `apache/airflow:3.x-python3.12`, thêm:
  - Java 17, `pyspark` (cùng bản cụm Spark), `apache-airflow-providers-apache-spark`, `-trino`, `-fab`;
  - dbt-trino trong **venv riêng** `/opt/dbt-venv`, để không xung đột thư viện với Airflow.
- `LocalExecutor`, `parallelism=16`. Bốn service: `apiserver`, `scheduler`, `dag-processor`, `triggerer`. Giới hạn RAM scheduler cao hơn các service khác, vì driver Spark chạy trong đó.
- Mount từ repo: `data_flow/lakehouse/dags/`, `dbt/`, `spark_jobs/` — vùng của nhóm luồng dữ liệu.
- Connection khai bằng biến môi trường: `AIRFLOW_CONN_TRINO_DEFAULT`, `AIRFLOW_CONN_SPARK_DEFAULT` (`spark://spark-master:7077`).
- Metrics: StatsD → `statsd-exporter` → Prometheus.

## 13. Superset

- Image tự build từ `apache/superset`, thêm driver `trino` và `psycopg2`.
- Metadata DB là PG `superset`, cache Redis.
- `superset-init` làm: `db upgrade`, tạo admin, `init`, **đăng ký sẵn database Trino**.

## 14. Elasticsearch + OpenMetadata

- ES 1 node, bật security, heap 1,5 GB, `nofile 65536`.
- `es-init` làm:
  - ILM `logs-7d` (xoá sau 7 ngày) và index template `logs-*`;
  - user `openmetadata`, user `filebeat` (chỉ ghi `logs-*`), user `grafana` (chỉ đọc `logs-*`).
- OpenMetadata 2.0.x 🔧:
  - Fernet key và cặp khoá RSA ký JWT **tự sinh**, không dùng khoá mặc định của compose mẫu;
  - chỉ bật metadata ingestion;
  - tạo sẵn service kết nối Trino.

## 15. Giám sát — bản cơ bản

Giai đoạn 1 chỉ dựng **nền cơ bản**. Ai cần theo dõi thêm thì tự mở rộng trong `observability/` theo `docs/huong-dan/them-giam-sat.md`. **Cảnh báo (alerting) để sau.**

### 15.1 Thu thập gì

| Đối tượng | Cách lấy | Thêm container? |
|---|---|---|
| Container: CPU, RAM, IO, restart, OOM | cAdvisor | có (`cadvisor`) |
| Máy chủ: CPU, RAM, **đĩa** | node-exporter | có (`node-exporter`) |
| Airflow: DAG/task chạy bao lâu, thành công hay lỗi | StatsD → `statsd-exporter` | có (`statsd-exporter`) |
| Spark: driver, executor | `PrometheusServlet` có sẵn; chi tiết job xem ở History Server | không |
| Trino: query chạy/xếp hàng/lỗi, bộ nhớ | endpoint `/metrics` có sẵn | không |
| Lakekeeper, object storage | endpoint metrics có sẵn | không |
| Log mọi container | Filebeat → ES `logs-*`, xem bằng Grafana | có (`filebeat`) |

Để sau, khi có người cần (đều chỉ là thêm một exporter theo hướng dẫn):

| Exporter | Dùng để |
|---|---|
| `postgres-exporter` | Kết nối, câu lệnh chậm |
| `kafka-exporter` | Consumer lag |
| Kafka JMX | Broker |
| NiFi | Endpoint Prometheus của NiFi 2.x cần xác thực |

### 15.2 Dashboard dựng sẵn

1. **Hệ thống:** CPU/RAM/đĩa máy chủ, tài nguyên từng container, container restart hoặc OOM.
2. **Job:** số task Airflow thành công/lỗi, thời gian chạy từng task theo ngày (thấy task nào chậm dần), Spark app, Trino query lỗi/xếp hàng.

Kèm datasource ES để xem log trong Grafana Explore.

### 15.3 Lưu giữ

- Prometheus: 15 ngày, tối đa 10 GB.
- Log trong ES: 7 ngày.
- Spark event log: 14 ngày.

## 16. Tài nguyên

`mem_limit` dưới đây là **trần**, không phải mức dùng thực tế.

| Nhóm | Trần RAM |
|---|---|
| Lưu trữ (postgres 2, redis 0,25, object storage 1, lakekeeper 0,5) | ~4 GB |
| Trino | 8 GB |
| Spark (master 0,5, worker 5, history 0,5) | 6 GB |
| Ingest (kafka 1,5, kafka-ui 0,5, nifi 3) | 5 GB |
| Airflow (scheduler 3 vì chứa driver Spark, 3 service còn lại 0,75 mỗi cái) | ~5 GB |
| Superset | 1,5 GB |
| Catalog (ES 2,5, OM 2, OM ingestion 2) | 6,5 GB |
| Giám sát (prometheus 1, grafana 0,5, filebeat 0,25, exporters ~0,5) | ~2,5 GB |
| **Tổng trần** | **~39 GB / 43 GB** |

Mức dùng thực tế dự kiến 20–26 GB. Sau khi chạy một tuần, mình chỉnh lại các trần này theo số liệu trong Grafana.

CPU 8 vCPU sẽ bị chia chồng. Trần `cpus` cho các service nặng: Trino 3, Spark worker 3, NiFi 2, ES 2. Spark và Trino chạy nặng cùng lúc sẽ giành CPU của nhau, nên lịch các job Spark lớn đặt vào giờ ít người truy vấn.

**Giới hạn đĩa** (Docker dùng chung phân vùng `/` với OS):

| Thành phần | Giới hạn |
|---|---|
| Log container | 50 MB × 3 |
| Kafka | 1 GB mỗi partition, 72 giờ |
| NiFi archive | 20 %, 6 giờ |
| Log trong ES | 7 ngày |
| Prometheus | 10 GB |
| Spark event log | 14 ngày |

Iceberg dọn file cũ bằng job `iceberg_maintenance.py`.

## 17. Bí mật

- `infra/scripts/tao-env.sh` tạo `.env` từ `.env.example` và **tự sinh** mọi mật khẩu và khoá bằng `openssl rand`:
  - mật khẩu PG từng app, object storage, ES;
  - khoá mã hoá Lakekeeper;
  - Airflow fernet và secret key, Superset `SECRET_KEY`;
  - NiFi single-user, Fernet của OM, cặp RSA của OM (đặt trong `secrets/`).
- `.env` và `secrets/` có `chmod 600`, nằm trong `.gitignore`. Chạy lại script **không ghi đè** giá trị đã có.
- **Sao lưu `.env` và `secrets/`** (mục 17.1). Mất khoá mã hoá thì dữ liệu Lakekeeper và OM không dùng lại được.

### 17.1 Sao lưu ra cloud bằng rclone

Service `backup` (thư mục `infra/backup/`): container nhỏ có `rclone`, `pg_dump`, `mc` và bộ lập lịch cron (`supercronic`).

| Sao lưu gì | Cách | Tần suất | Giữ |
|---|---|---|---|
| Mọi DB PostgreSQL (Lakekeeper catalog, OM, Airflow, Superset, nifi, serving) | `pg_dump -Fc` từng DB | Hằng ngày 01:00 | 14 bản |
| `.env`, `secrets/` | Nén tar | Hằng ngày + mỗi khi đổi | 14 bản |
| Flow NiFi | Export flow definition qua API | Hằng ngày | 14 bản |
| Cấu hình Grafana | Đã nằm trong git (`observability/`), không cần | — | — |
| Dữ liệu Iceberg (`warehouse`) | **Giai đoạn 1 không sao lưu** — lớn, và nạp lại được từ nguồn/Kafka. Sau họp, nếu có bảng không nạp lại được thì `rclone sync` riêng các bảng đó | — | — |

- Đích: rclone remote do bạn cấu hình (Google Drive, S3, OneDrive…). File `rclone.conf` nằm trong `secrets/`, không commit.
- **Mã hoá trước khi đẩy lên** bằng remote `crypt` của rclone, vì bản sao có chứa `.env` và khoá. Mật khẩu crypt **cất ngoài server**: mất nó là không giải mã được bản sao.
- Kết quả mỗi lần chạy (thành công/lỗi, dung lượng, thời gian) ghi ra log, Filebeat thu về ES và hiện trên dashboard Hệ thống.
- `infra/backup/README.md` có quy trình khôi phục, và **thử khôi phục một lần** vào DB tạm ngay khi dựng xong.

## 18. Tổ chức code

### 18.1 Cây thư mục — chia theo vai trò

Thư mục cấp 1 bám đúng các khối trong hình kiến trúc ban đầu. Mỗi người mở repo ra là biết ngay thư mục nào của mình:

| Thư mục | Khối trong hình | Phụ trách | Làm gì ở đây |
|---|---|---|---|
| `infra/` | Nền tảng (Kafka, NiFi, OpenMetadata, lakehouse, BI, giám sát — phần **dựng và chạy**) | duc_anh | Compose, cấu hình, image, script khởi tạo của mọi thành phần |
| `data_flow/sources/` | Producers, DBMS | thu_hien, luu_ly | Producer, DB nguồn mẫu |
| `data_flow/ingestion/` | Kafka → NiFi ← OpenMetadata (đồng bộ nguồn → bronze) | **duc_anh** | Flow NiFi, khai báo topic, quy ước tag/custom property OM, hợp đồng bronze |
| `data_flow/lakehouse/`, `data_flow/bi/` | bronze → silver → gold, Superset | thu_hien, luu_ly | DAG, job Spark, dbt, dashboard Superset |
| `observability/` | metrics: Prometheus + Grafana, logging: Elasticsearch | xuan_kien | Dashboard, cấu hình scrape thêm, (sau này) luật cảnh báo |
| `serving_system/` | Serving system (chatbot multi-agent) | xuan_kien | Code chatbot/agent và compose của nó |
| `docs/` | — | cả nhóm | Kiến trúc, quyết định, hướng dẫn |

```
lakehouse/
├── README.md                  # bản đồ: thư mục ↔ người phụ trách ↔ bắt đầu từ đâu
├── docker-compose.yml         # include compose của từng vùng
├── Makefile  .env.example
├── .github/CODEOWNERS         # thư mục nào ai duyệt PR
│
├── infra/                     # ── duc_anh: NỀN TẢNG ──────────────────────────
│   ├── README.md              # bảng thành phần, cổng, phụ thuộc; quy ước; cách thêm thành phần
│   ├── postgres/              # mỗi thư mục: compose.yml + cấu hình + README.md
│   ├── object-storage/
│   ├── lakekeeper/
│   ├── trino/
│   ├── spark/
│   ├── kafka/
│   ├── nifi/
│   ├── airflow/
│   ├── superset/
│   ├── elasticsearch/
│   ├── openmetadata/
│   ├── monitoring/            # chạy Prometheus, Grafana, Filebeat, exporter nền
│   └── scripts/               # tao-env.sh, ssh-config.example, kiem-tra/, server/
│
├── data_flow/                 # ── LUỒNG DỮ LIỆU ───────────────────────────────
│   ├── README.md              # sơ đồ luồng, ai lo đoạn nào, hợp đồng bronze, quy ước đặt tên
│   ├── sources/               # thu_hien, luu_ly: producer, DB nguồn giả lập (compose.yml riêng)
│   ├── ingestion/             # duc_anh: nifi_flows/ (export JSON), kafka_topics.yaml, openmetadata/ (tag, custom property)
│   ├── lakehouse/             # thu_hien, luu_ly:
│   │   ├── dags/              # Airflow DAG (mount vào Airflow)
│   │   ├── spark_jobs/        # job PySpark bronze → silver, bảo trì bảng
│   │   └── dbt/               # dự án dbt silver → gold
│   └── bi/                    # export dashboard/dataset Superset
│
├── observability/             # ── xuan_kien: GIÁM SÁT ──────────────────────────
│   ├── README.md              # hạ tầng cấp gì; cách thêm scrape/dashboard
│   ├── prometheus/            # file scrape bổ sung (*.yml), Prometheus tự nạp
│   ├── grafana/dashboards/    # dashboard JSON (có sẵn 2 bản nền), Grafana tự nạp
│   └── alerting/              # để sau
│
├── serving_system/            # ── xuan_kien: CHATBOT ───────────────────────────
│   ├── README.md              # điểm truy cập đã cấp sẵn (Trino, OM MCP, ES, Prometheus, PG serving)
│   └── compose.yml            # xuan_kien tự thêm service; đã nằm sẵn trong network lakehouse
│
└── docs/
    ├── README.md
    ├── kien-truc-va-phuong-an.md  thiet-ke-ha-tang-core.md
    ├── quyet-dinh/
    └── huong-dan/
```

**Ranh giới giữa các vùng:**
- `infra/` **dựng engine**, các vùng khác **đặt nội dung** vào. Engine tự nạp nội dung từ thư mục của người phụ trách:
  - Airflow mount `data_flow/lakehouse/dags`, `spark_jobs`, `dbt`;
  - Grafana nạp `observability/grafana/dashboards`;
  - Prometheus nạp `observability/prometheus/*.yml` (`scrape_config_files`);
  - script `infra/scripts/kafka-topics.sh` tạo topic theo `data_flow/ingestion/kafka_topics.yaml`.
- Ai cần thêm service thì viết `compose.yml` trong vùng của mình (`data_flow/sources/`, `serving_system/`). `docker-compose.yml` gốc đã `include` sẵn các file này, không phải sửa `infra/`.
- Cần thay đổi trong `infra/` thì mở PR, hoặc báo duc_anh. `CODEOWNERS` tự gán người duyệt theo thư mục.

README của `data_flow/`, `observability/`, `serving_system/` mở đầu bằng bảng **"Hạ tầng cấp cho bạn"**: endpoint, biến môi trường, tài khoản, giới hạn tài nguyên. Đó là hợp đồng giữa người làm hạ tầng và người dùng hạ tầng.

### 18.2 Khuôn README cho mỗi thành phần

Mọi `infra/<thành phần>/README.md` theo cùng khuôn, để ai mở thư mục nào cũng đọc theo một cách:

```markdown
# <Tên thành phần>

**Vai trò:** một câu — làm gì trong hệ thống.
**Phụ thuộc:** service cần lên trước.   **Ai dùng:** service nào gọi tới.

## Truy cập
| Cổng / URL | Dùng để | Đăng nhập (biến trong .env) |

## Cấu hình
| File / biến | Ý nghĩa | Giá trị mặc định |

## Vận hành
Lệnh hay dùng: bật/tắt, xem log, kiểm tra sức khoẻ (`scripts/kiem-tra/<thành phần>.sh`).

## Mở rộng
Cách làm những việc hay gặp (ví dụ Trino: thêm catalog; Spark: thêm worker; Kafka: tạo topic).

## Sự cố thường gặp
| Triệu chứng | Nguyên nhân | Cách xử lý |
```

### 18.3 Hướng dẫn ngắn theo việc (`docs/huong-dan/`)

Mỗi file 1 trang, đi thẳng vào các bước:

| File | Cho ai | Nội dung |
|---|---|---|
| `bat-dau.md` | Mọi người | Cấu hình ssh tunnel, mở các UI, tài khoản lấy ở đâu |
| `them-dag-airflow.md` | Nhóm luồng | Viết DAG, gọi Spark/dbt, kiểm trên máy rồi đẩy lên |
| `them-job-spark.md` | Nhóm luồng | Khuôn job PySpark đọc/ghi Iceberg, chạy thử, xem History Server |
| `them-model-dbt.md` | Nhóm luồng | Thêm model silver → gold, chạy `dbt build` |
| `them-luong-nifi.md` | Nhóm luồng | Import flow, controller service có sẵn, export lưu vào repo |
| `them-giam-sat.md` | Mọi người | Thêm target scrape / exporter, thêm dashboard Grafana (đặt JSON vào `observability/grafana/dashboards/`) |
| `them-thanh-phan.md` | Người làm hạ tầng | Thêm service mới vào `infra/` theo quy ước |
| `van-hanh.md` | Người trực | Bật/tắt, xem log, sao lưu `.env`/`secrets/`, dọn đĩa |

### 18.4 Quy ước làm việc nhóm

- Nhánh `main` luôn chạy được. Mỗi việc một nhánh, gộp qua Pull Request.
- `CODEOWNERS`: mỗi thư mục cấp 1 do người phụ trách duyệt (bảng 18.1).
- Mỗi thư mục trong `infra/` thay đổi thì cập nhật README của chính nó trong cùng PR.
- **Lên server:** server giữ một bản clone chỉ theo `main`, tự `git pull` định kỳ. Thay đổi `data_flow/` (DAG, dbt, job) tự có hiệu lực sau khi merge. Thay đổi `infra/` thì người làm hạ tầng chạy `make up` để áp. Không sửa file trực tiếp trên server.
- **Dùng chung server:** chỉ người làm hạ tầng chạy `make down`/`make clean` (`make clean` đòi gõ xác nhận). Thử nghiệm dùng namespace `dev_<tên>`.
- `Makefile`:

| Lệnh | Tác dụng |
|---|---|
| `make help` | Liệt kê lệnh |
| `make env` | Tạo `.env` |
| `make up` | Bật tất cả |
| `make up p=core` | Bật một nhóm |
| `make ps` | Xem trạng thái |
| `make logs s=<service>` | Xem log một service |
| `make test` | Smoke test toàn hệ thống |
| `make down` | Tắt, giữ dữ liệu |
| `make clean` | Xoá cả volume, hỏi xác nhận |

## 19. Thế nào là "thông suốt" — `make test`

| # | Kiểm | Chứng minh |
|---|---|---|
| 1 | Mọi container `healthy`, mọi job init `exited 0` | Hệ thống lên được |
| 2 | Từng role đăng nhập được DB của mình; role A **không** vào được DB của role B | Tách quyền PG |
| 3 | Trino: `CREATE TABLE iceberg.bronze.smoke AS SELECT * FROM tpch.tiny.orders`, đọc lại đủ số dòng | Trino ↔ Lakekeeper ↔ object storage |
| 4 | Lakekeeper API liệt kê thấy bảng; object storage có file Parquet dưới `warehouse/` | Catalog và lưu trữ khớp nhau |
| 5 | Airflow DAG `smoke_lakehouse` gồm hai bước: **Spark** `MERGE INTO silver.smoke` từ bronze, rồi **dbt-trino** build `gold.smoke_summary` từ silver. DAG thành công | Airflow ↔ Spark ↔ Trino ↔ dbt trên **cùng một bộ bảng** |
| 6 | Spark History Server có app `smoke_bronze_to_silver` | Theo dõi được job Spark |
| 7 | Kafka: tạo topic `smoke`, gửi rồi nhận lại 1 bản ghi | Kafka |
| 8 | NiFi API trả về; từ container NiFi gọi được `kafka:9092`, `lakekeeper:8181`, `postgres:5432` | NiFi nối được tới đích |
| 9 | Superset API: test connection Trino OK, truy vấn `gold.smoke_summary` có số | BI ↔ lakehouse |
| 10 | OpenMetadata: chạy ingestion Trino, tìm thấy cả 3 bảng smoke | Catalog quét được lakehouse |
| 11 | Prometheus: mọi target `up`, có metrics của DAG smoke và Spark app. ES `logs-*` có log của từng container. Grafana mở được 2 dashboard nền | Giám sát |
| 12 | `make down && make up`, chạy lại #3, bảng vẫn còn | Dữ liệu bền qua restart |

Bài kiểm chạy xong tự dọn bảng và topic smoke.

## 20. Thứ tự build

Mỗi bước xong khi phần tương ứng của `make test` đạt. B0–B3 chạy thử được trên laptop trước khi server có Docker.

| Bước | Nội dung | Kiểm |
|---|---|---|
| B0 | Khung repo (đủ 4 vùng + README theo khuôn, CODEOWNERS, mẫu issue), lệnh `lh` + sudoers mẫu, script tạo tài khoản theo [quy tắc dùng chung](quy-tac-dung-chung.md), `tao-env.sh`, `ssh-config.example`, Makefile, PostgreSQL + init, Redis, object storage (Silo) + init + **kiểm STS**; chốt tag image | #1, #2, kiểm QĐ-006 |
| B1 | Lakekeeper, Trino, Spark (master, worker, history) + **POC NiFi → Iceberg** bằng container NiFi tạm (điểm dễ gãy nhất, làm sớm) | #3, #4, #12, Spark đọc được `bronze.smoke`, POC QĐ-002 |
| B2 | **Observability**: Prometheus, exporters, Grafana, Elasticsearch + `es-init`, Filebeat (đi sớm để theo dõi được các bước sau) | một phần #11 |
| B3 | Airflow + dbt + spark-submit + DAG smoke + DAG bảo trì | #5, #6 |
| B4 | Kafka, Kafka UI, NiFi chính thức (cấu hình từ kết quả POC) | #7, #8 |
| B5 | Superset | #9 |
| B6 | OpenMetadata + ingestion (dùng ES đã có từ B2) | #10, đủ #11 |
| B7 | Sao lưu: service `backup`, rclone ra cloud (mã hoá), thử khôi phục | Có bản sao trên cloud; khôi phục được DB `lakekeeper` vào DB tạm |

## 21. Còn mở

1. Sau buổi họp 01/12: Kafka EXTERNAL listener, loại DB nguồn, driver JDBC cho NiFi.
2. Để sau: cảnh báo (alerting) và kênh nhận cảnh báo; exporter cho PG, Kafka, NiFi.
