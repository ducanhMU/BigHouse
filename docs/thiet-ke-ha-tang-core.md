# Thiết kế hạ tầng core — giai đoạn 1

> **Mục tiêu:** dựng đủ các thành phần, nối chúng với nhau, **theo dõi được hiệu năng**, và chứng minh hệ thống **thông suốt** bằng một bài kiểm tự động. Sau đó team vào thiết kế và vận hành luồng dữ liệu trên nền này.
>
> **Ngoài phạm vi:** nguồn dữ liệu → Kafka (chốt sau buổi họp 01/12), luồng dữ liệu thật, mô hình dbt/job Spark thật, dashboard nghiệp vụ, chatbot.
>
> Các mục đánh dấu 🔧 là chỗ còn cần chốt.

## 1. Tổng thể

```mermaid
flowchart TB
  subgraph HOST["Server nhóm · Docker Compose · network lakehouse · cổng chỉ bind 127.0.0.1"]
    subgraph STORE["Lưu trữ & catalog"]
      PG[("PostgreSQL 17<br/>+ pgvector")]
      RD[("Redis")]
      MN[("MinIO<br/>S3 + STS")]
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

- **Một network `lakehouse`.** Các container gọi nhau bằng tên service (`postgres:5432`, `minio:9000`, `lakekeeper:8181`…).
- **Không có reverse proxy ở giai đoạn 1.** Mỗi UI mở một cổng riêng, **chỉ trên `127.0.0.1`** của server. Mọi người vào qua ssh tunnel với file `~/.ssh/config` mẫu (mục 4). Traefik và SSO để giai đoạn 2 ([QĐ-004](quyet-dinh/004-cong-giao-dien-reverse-proxy.md)).
- Spark và Trino chạy song song, chia vai theo loại tải ([QĐ-005](quyet-dinh/005-spark-va-trino-chia-vai.md)).

## 2. Danh sách dịch vụ

🔧 Phiên bản là **mục tiêu**. Tag chính xác sẽ kiểm ở bước B0 và ghim trong `.env`.

| Nhóm (profile) | Service | Image (mục tiêu) | Vai trò |
|---|---|---|---|
| **core** | `postgres` + job `pg-init` | `pgvector/pgvector:pg17` | DB dùng chung; init tạo DB/role/extension, chạy lại không tạo trùng |
| core | `redis` | `redis:7.4` | Cache Superset |
| core | `minio` + job `minio-init` | `minio/minio` (bản cuối có image) 🔧 | S3 + STS; init tạo bucket/user/policy |
| core | `lakekeeper` + job `lakekeeper-migrate`, `lakekeeper-init` | `quay.io/lakekeeper/catalog` | Iceberg REST; init bootstrap, warehouse, namespace |
| core | `trino` | `trinodb/trino` | Engine truy vấn |
| core | `spark-master`, `spark-worker`, `spark-history` | tự build `apache/spark:3.5.x` + Iceberg runtime 🔧 | Engine xử lý |
| **ingest** | `kafka` | `apache/kafka` 4.x | Broker KRaft 1 node |
| ingest | `kafka-ui` | `ghcr.io/kafbat/kafka-ui` | UI Kafka |
| ingest | `nifi` | `apache/nifi` 2.x (bản có `PutIcebergRecord`) | Ingest |
| **orchestration** | `airflow-init`, `airflow-apiserver`, `-scheduler`, `-dag-processor`, `-triggerer` | tự build `apache/airflow:3.x` + Java 17 + pyspark + dbt-trino | Điều phối |
| **bi** | `superset-init`, `superset` | tự build `apache/superset` + driver Trino | BI |
| **catalog** | `elasticsearch` + job `es-init` | `elasticsearch:8.x` 🔧 (theo bản OM hỗ trợ) | Search của OM + kho log |
| catalog | `openmetadata-migrate`, `openmetadata`, `openmetadata-ingestion` | `openmetadata/server`, `openmetadata/ingestion` 2.0.x 🔧 | Catalog |
| **observability** | `prometheus`, `grafana` | `prom/prometheus` 3.x, `grafana/grafana` | Metrics, dashboard, cảnh báo |
| observability | `cadvisor`, `node-exporter`, `postgres-exporter`, `kafka-exporter`, `statsd-exporter` | | Thu metrics |
| observability | `filebeat` | `elastic/filebeat` (cùng bản ES) | Thu log container → ES |

`make up` bật **tất cả**. Profile chỉ dùng khi muốn chạy một phần, ví dụ thử trên laptop.

**Không có trong giai đoạn 1:** Traefik và SSO (sang giai đoạn 2), Kibana (Grafana đã xem được log trong ES).

## 3. Thứ tự khởi động

```mermaid
flowchart LR
  PG["postgres"] --> PGI["pg-init"]
  MN["minio"] --> MNI["minio-init"]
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
| 9000 / 9001 | MinIO S3 API / console | root MinIO |
| 8181 | Lakekeeper UI + API | không xác thực |
| 8080 | Trino UI + JDBC | tên tuỳ ý (chưa bật xác thực) |
| 8090 / 18080 | Spark master UI / Spark History | — |
| 8081 | Airflow | admin trong `.env` |
| 8082 | Kafka UI | user/pass trong `.env` |
| 8443 | NiFi (HTTPS tự ký) | single-user NiFi |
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

## 6. MinIO

| Bucket | Dùng cho |
|---|---|
| `warehouse` | Iceberg: mọi bảng bronze/silver/gold |
| `landing` | File thô: phương án dự phòng của QĐ-002, file tải lên |
| `spark-events` | Event log của Spark, để History Server đọc |
| `backup` | Dump PG, export flow NiFi |

| User MinIO | Quyền | Dùng bởi |
|---|---|---|
| `lakekeeper` | RW `warehouse` + `sts:AssumeRole` | Lakekeeper cấp credential tạm cho NiFi, Trino, Spark |
| `spark` | RW `spark-events`, `landing` (+ `warehouse` dự phòng) | Spark |
| `backup` | RW `backup` | Script sao lưu |

## 7. Lakekeeper + Iceberg

- `lakekeeper-init` làm:
  - bootstrap;
  - tạo warehouse `lakehouse`: S3 flavor `minio`, endpoint `http://minio:9000`, path-style, **STS bật** (vended credentials);
  - tạo namespace `bronze`, `silver`, `gold`.
  Script kiểm trước khi tạo, nên chạy lại không lỗi.
- Giai đoạn 1 chưa bật xác thực (`allowall`), chỉ truy cập được qua network Docker và tunnel.
- `LAKEKEEPER__PG_ENCRYPTION_KEY` để trong `.env`. **Mất khoá này là mất warehouse**, nên phải sao lưu.

## 8. Trino — engine truy vấn

- 1 node (coordinator kiêm worker). `-Xmx3G`, `query.max-memory-per-node=1.5GB`, `cpus: 3`.
- Catalog:
  - `iceberg`: REST → `http://lakekeeper:8181/catalog`, warehouse `lakehouse`, vended credentials, `fs.native-s3.enabled`, endpoint MinIO, path-style.
  - `tpch`: dữ liệu mẫu cho bài kiểm.
- Chưa bật xác thực. User theo vai trò và `rules.json` làm khi bên chatbot cần.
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
- Code job đặt ở `spark/jobs/` trong repo, mount vào Airflow. Mình cung cấp 2 job mẫu:
  - `smoke_bronze_to_silver.py`: đọc bronze, dedupe, `MERGE INTO` silver;
  - `iceberg_maintenance.py`: `rewrite_data_files`, `expire_snapshots`, `remove_orphan_files` cho mọi bảng.

## 10. Kafka

- KRaft 1 node, `apache/kafka` (không dùng Bitnami).
- Listener: `INTERNAL://kafka:9092` (các container), `CONTROLLER://:9093`, `EXTERNAL://${KAFKA_EXTERNAL_HOST}:9094` 🔧.
- Mặc định chống đầy đĩa:
  - `log.retention.hours=72`, `log.retention.bytes=1073741824` (1 GB mỗi partition);
  - `auto.create.topics.enable=false`;
  - `num.partitions=3`.
- Metrics: JMX exporter java agent (cổng 7071) và `kafka-exporter` (lag của từng consumer group).

## 11. NiFi

- `apache/nifi` 2.x, single-user (mật khẩu ≥ 12 ký tự, trong `.env`), HTTPS tự ký ở `127.0.0.1:8443`.
- Heap `2g`, giới hạn container 3 GB, `cpus: 2`.
- Mỗi repo một named volume (không symlink): flowfile, content, provenance, database, state, conf, logs.
- `archive.max.retention.period=6 hours`, `archive.max.usage.percentage=20%`.
- Driver JDBC đặt trong volume `/opt/nifi/jdbc`, có sẵn driver PostgreSQL. Driver nguồn khác thêm sau họp.
- Core chỉ yêu cầu NiFi lên được và nối được tới Kafka, Lakekeeper, PG. POC `PutIcebergRecord` làm ở B2.

## 12. Airflow + dbt

- Image tự build từ `apache/airflow:3.x-python3.12`, thêm:
  - Java 17, `pyspark` (cùng bản cụm Spark), `apache-airflow-providers-apache-spark`, `-trino`, `-fab`;
  - dbt-trino trong **venv riêng** `/opt/dbt-venv`, để không xung đột thư viện với Airflow.
- `LocalExecutor`, `parallelism=16`. Bốn service: `apiserver`, `scheduler`, `dag-processor`, `triggerer`. Giới hạn RAM scheduler cao hơn các service khác, vì driver Spark chạy trong đó.
- Mount từ repo: `airflow/dags/`, `dbt/`, `spark/jobs/`. Đây là **chỗ của teammate**.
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

## 15. Giám sát — theo dõi hiệu năng job và phát hiện bất thường

### 15.1 Thu thập gì, từ đâu

| Đối tượng | Câu hỏi cần trả lời | Nguồn metrics |
|---|---|---|
| **Airflow** | DAG/task nào fail? Task nào chạy lâu bất thường? Task có xếp hàng chờ không? | statsd-exporter: `dag_run.duration`, `ti.finish` theo trạng thái, `task.duration`, `pool.queued_slots` |
| **Spark** | Job chậm ở stage nào? Executor có bị thiếu RAM, spill, GC nhiều không? | PrometheusServlet (driver + executor) + **History Server** để xem chi tiết stage/skew |
| **Trino** | Query nào chậm hoặc lỗi? Có query xếp hàng không? | `/metrics`: running/queued/failed queries, CPU, bộ nhớ; UI Trino để xem từng query |
| **NiFi** | Hàng đợi có dồn không? Có chạm back-pressure không? Luồng có lỗi không? | 🔧 Endpoint Prometheus của NiFi 2.x cần xác thực, kiểm cách scrape ở B2 (token dịch vụ hoặc exporter nhỏ gọi API) |
| **Kafka** | Consumer (NiFi) có tụt lag không? Broker có ổn không? | `kafka-exporter` (lag theo group/topic) + JMX |
| **PostgreSQL** | Kết nối có gần chạm giới hạn không? Có câu lệnh chậm không? | postgres-exporter + `pg_stat_statements` |
| **Lakekeeper, MinIO** | Catalog và kho lưu trữ có ổn không? | endpoint metrics có sẵn |
| **Container** | Container nào ăn CPU/RAM? Có bị OOMKilled hay restart lặp không? | cAdvisor |
| **Máy chủ** | Còn bao nhiêu CPU, RAM, **đĩa**? | node-exporter |
| **Log** | Lỗi gì, ở đâu, lúc nào? | Filebeat → ES `logs-*`, xem bằng Grafana (Explore / panel log) |

### 15.2 Dashboard dựng sẵn (Grafana provision từ repo)

1. **Tổng quan hệ thống**: trạng thái từng service, CPU/RAM/đĩa máy chủ, container restart hoặc OOM.
2. **Sức khoẻ job**: tỉ lệ thành công của DAG/task, top task chậm, thời gian chạy so với trung bình 7 ngày, Spark app đang chạy, Trino query lỗi/xếp hàng.
3. **Ingest**: lag Kafka theo consumer group, hàng đợi NiFi (khi scrape được).
4. **Log**: lọc theo service, mức độ, từ khoá.

Dashboard chi tiết theo từng luồng do xuan_kien và các teammate dựng thêm.

### 15.3 Cảnh báo cơ bản (Grafana alerting)

| Cảnh báo | Điều kiện (mặc định, chỉnh sau) |
|---|---|
| Task Airflow fail | Bất kỳ task nào kết thúc `failed` |
| Task chạy lâu bất thường | Thời gian > 2 × trung bình 7 ngày của chính task đó |
| Kafka lag tăng | Lag của một group tăng liên tục 15 phút |
| Đĩa máy chủ | > 80 % (cảnh báo), > 90 % (nghiêm trọng) |
| Container | OOMKilled, hoặc restart > 3 lần trong 10 phút |
| PG kết nối | > 80 % `CONNECTION LIMIT` của một DB |
| Trino | Query fail > 5 lần trong 10 phút |

🔧 Kênh nhận cảnh báo (Telegram/Slack/email) chốt với nhóm. Giai đoạn 1 xem trên Grafana.

### 15.4 Lưu giữ

- Prometheus giữ 15 ngày, tối đa 10 GB.
- Log trong ES giữ 7 ngày.
- Spark event log giữ 14 ngày (`spark.history.fs.cleaner`).

## 16. Tài nguyên

`mem_limit` dưới đây là **trần**, không phải mức dùng thực tế.

| Nhóm | Trần RAM |
|---|---|
| Lưu trữ (postgres 2, redis 0,25, minio 1, lakekeeper 0,5) | ~4 GB |
| Trino | 4 GB |
| Spark (master 0,5, worker 5, history 0,5) | 6 GB |
| Ingest (kafka 1,5, kafka-ui 0,5, nifi 3) | 5 GB |
| Airflow (scheduler 3 vì chứa driver Spark, 3 service còn lại 0,75 mỗi cái) | ~5 GB |
| Superset | 1,5 GB |
| Catalog (ES 2,5, OM 2, OM ingestion 2) | 6,5 GB |
| Giám sát (prometheus 1, grafana 0,5, filebeat 0,25, exporters ~0,5) | ~2,5 GB |
| **Tổng trần** | **~35 GB / 43 GB** |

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

- `scripts/tao-env.sh` tạo `.env` từ `.env.example` và **tự sinh** mọi mật khẩu và khoá bằng `openssl rand`:
  - mật khẩu PG từng app, MinIO, ES;
  - khoá mã hoá Lakekeeper;
  - Airflow fernet và secret key, Superset `SECRET_KEY`;
  - NiFi single-user, Fernet của OM, cặp RSA của OM (đặt trong `secrets/`).
- `.env` và `secrets/` có `chmod 600`, nằm trong `.gitignore`. Chạy lại script **không ghi đè** giá trị đã có.
- **Sao lưu `.env` và `secrets/`.** Mất khoá mã hoá thì dữ liệu Lakekeeper và OM không dùng lại được.

## 18. Cấu trúc repo

```
lakehouse/
├── docker-compose.yml          # chỉ gồm include: các file trong compose/
├── compose/                    # core.yml ingest.yml orchestration.yml bi.yml catalog.yml observability.yml
├── services/<service>/         # cấu hình, Dockerfile, script init của từng service
├── airflow/dags/               # ← teammate: DAG (có DAG mẫu smoke + bảo trì Iceberg)
├── spark/jobs/                 # ← teammate: job PySpark (có 2 job mẫu)
├── dbt/                        # ← teammate: dự án dbt (có model mẫu smoke)
├── nifi/flows/                 # ← teammate: flow export (JSON)
├── grafana/dashboards/         # ← xuan_kien: dashboard (có 4 dashboard nền)
├── scripts/
│   ├── tao-env.sh  ssh-config.example
│   ├── kiem-tra/               # smoke test từng bước + toàn hệ thống
│   └── server/                 # cài Docker (quản trị chạy)
├── .env.example  Makefile  README.md
└── docs/
```

`Makefile`:

| Lệnh | Tác dụng |
|---|---|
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
| 3 | Trino: `CREATE TABLE iceberg.bronze.smoke AS SELECT * FROM tpch.tiny.orders`, đọc lại đủ số dòng | Trino ↔ Lakekeeper ↔ MinIO |
| 4 | Lakekeeper API liệt kê thấy bảng; MinIO có file Parquet dưới `warehouse/` | Catalog và lưu trữ khớp nhau |
| 5 | Airflow DAG `smoke_lakehouse` gồm hai bước: **Spark** `MERGE INTO silver.smoke` từ bronze, rồi **dbt-trino** build `gold.smoke_summary` từ silver. DAG thành công | Airflow ↔ Spark ↔ Trino ↔ dbt trên **cùng một bộ bảng** |
| 6 | Spark History Server có app `smoke_bronze_to_silver` | Theo dõi được job Spark |
| 7 | Kafka: tạo topic `smoke`, gửi rồi nhận lại 1 bản ghi | Kafka |
| 8 | NiFi API trả về; từ container NiFi gọi được `kafka:9092`, `lakekeeper:8181`, `postgres:5432` | NiFi nối được tới đích |
| 9 | Superset API: test connection Trino OK, truy vấn `gold.smoke_summary` có số | BI ↔ lakehouse |
| 10 | OpenMetadata: chạy ingestion Trino, tìm thấy cả 3 bảng smoke | Catalog quét được lakehouse |
| 11 | Prometheus: mọi target `up`, có metrics của DAG smoke và Spark app. ES `logs-*` có log của từng container. Grafana mở được 4 dashboard nền | Giám sát |
| 12 | `make down && make up`, chạy lại #3, bảng vẫn còn | Dữ liệu bền qua restart |

Bài kiểm chạy xong tự dọn bảng và topic smoke.

## 20. Thứ tự build

Mỗi bước xong khi phần tương ứng của `make test` đạt. B0–B3 chạy thử được trên laptop trước khi server có Docker.

| Bước | Nội dung | Kiểm |
|---|---|---|
| B0 | Khung repo, `tao-env.sh`, `ssh-config.example`, Makefile, PostgreSQL + init, Redis, MinIO + init; chốt tag image | #1, #2 |
| B1 | Lakekeeper, Trino, Spark (master, worker, history) | #3, #4, #12, Spark đọc được `bronze.smoke` |
| B2 | **Observability**: Prometheus, exporters, Grafana, Elasticsearch + `es-init`, Filebeat (đi sớm để theo dõi được các bước sau) | một phần #11 |
| B3 | Airflow + dbt + spark-submit + DAG smoke + DAG bảo trì | #5, #6 |
| B4 | Kafka, Kafka UI, NiFi; **POC NiFi → Iceberg** | #7, #8, POC QĐ-002 |
| B5 | Superset | #9 |
| B6 | OpenMetadata + ingestion (dùng ES đã có từ B2) | #10, đủ #11 |

## 21. Cần chốt

1. 🔧 MinIO: ghim bản cuối có image, hay đổi sang S3 khác? Điều kiện bắt buộc là có STS.
2. 🔧 Kênh nhận cảnh báo (Telegram/Slack/email).
3. 🔧 Phân chia observability: mình dựng nền + 4 dashboard + cảnh báo cơ bản; xuan_kien mở rộng.
4. Sau họp 01/12: Kafka EXTERNAL listener, loại DB nguồn, driver JDBC cho NiFi.
