# Thiết kế hạ tầng core — giai đoạn 1

> **Mục tiêu:** dựng đủ các thành phần, nối chúng với nhau, và chứng minh hệ thống **thông suốt** bằng một bài kiểm tự động.
> Sau đó team vào thiết kế và vận hành luồng dữ liệu trên nền này.
>
> **Ngoài phạm vi:** nguồn dữ liệu → Kafka (chốt sau buổi họp ngày 01/12), luồng dữ liệu thật, mô hình dbt thật, dashboard, chatbot.
>
> Bản này để **tinh chỉnh trước khi build**. Các mục đánh dấu 🔧 là chỗ cần bạn chốt.

## 1. Tổng thể

```mermaid
flowchart TB
  subgraph HOST["Server nhóm · Docker Compose · network lakehouse"]
    TF["Traefik<br/>127.0.0.1:80"]

    subgraph CORE["profile core"]
      PG[("PostgreSQL 17<br/>+ pgvector")]
      RD[("Redis")]
      MN[("MinIO<br/>S3 + STS")]
      LK["Lakekeeper<br/>Iceberg REST"]
      TR["Trino"]
    end

    subgraph INGEST["profile ingest"]
      KF["Kafka KRaft"]
      KUI["Kafka UI"]
      NF["NiFi 2.x"]
    end

    subgraph ORCH["profile orchestration"]
      AF["Airflow 3<br/>+ dbt-trino"]
    end

    subgraph BI["profile bi"]
      SS["Superset"]
    end

    subgraph CAT["profile catalog"]
      ES[("Elasticsearch")]
      OM["OpenMetadata server"]
      OMI["OM ingestion"]
    end

    subgraph OBS["profile observability"]
      PR["Prometheus"]
      GF["Grafana"]
      FB["Filebeat"]
      KB["Kibana"]
    end

    SP["Spark · profile spark (tuỳ chọn)"]
  end

  LK --> PG
  LK -->|STS, credential tạm| MN
  TR --> LK
  TR --> MN
  NF --> KF
  NF --> LK
  NF --> PG
  AF --> PG
  AF --> TR
  SS --> PG
  SS --> RD
  SS --> TR
  OM --> PG
  OM --> ES
  OMI --> PG
  OMI --> TR
  OMI --> KF
  FB --> ES
  KB --> ES
  GF --> PR
  SP --> LK
  TF -.->|định tuyến theo tên miền con| CORE
  TF -.-> INGEST
  TF -.-> ORCH
  TF -.-> BI
  TF -.-> CAT
  TF -.-> OBS
```

- **Một network `lakehouse`.** Các container gọi nhau bằng tên service (`postgres:5432`, `minio:9000`, `lakekeeper:8181`…).
- **Chỉ Traefik mở cổng ra host, và chỉ trên `127.0.0.1`.** Một vài cổng cho client như DBeaver/JDBC cũng bind `127.0.0.1` (mục 4). Không có gì nghe trên IP của server.
- **Người dùng vào bằng:** `ssh -L 8080:localhost:80 -L 5432:localhost:5432 -L 8085:localhost:8085 <server>`, rồi mở `http://<app>.localhost:8080`.

## 2. Danh sách dịch vụ

🔧 Phiên bản dưới đây là **mục tiêu**. Tag chính xác sẽ kiểm lại lúc build (bước B0) và ghim trong `.env`.

| Service | Image (mục tiêu) | Profile | Vai trò | Phụ thuộc |
|---|---|---|---|---|
| `traefik` | `traefik:v3` | core | Cổng UI duy nhất | — |
| `postgres` | `pgvector/pgvector:pg17` | core | DB dùng chung | — |
| `pg-init` | `postgres:17` (job) | core | Tạo DB/role/extension, chạy lại không tạo trùng | postgres |
| `redis` | `redis:7.4` | core | Cache Superset | — |
| `minio` | `minio/minio` (bản cuối có image) 🔧 | core | S3 + STS | — |
| `minio-init` | `minio/mc` (job) | core | Bucket, user, policy | minio |
| `lakekeeper` | `quay.io/lakekeeper/catalog` | core | Iceberg REST catalog | postgres, minio |
| `lakekeeper-migrate` | (cùng image, job) | core | Migrate schema DB | postgres |
| `lakekeeper-init` | `curlimages/curl` (job) | core | Bootstrap, warehouse, namespace bronze/silver/gold | lakekeeper |
| `trino` | `trinodb/trino` | core | Query engine (coordinator kiêm worker) | lakekeeper |
| `kafka` | `apache/kafka` 4.x | ingest | Broker KRaft 1 node | — |
| `kafka-ui` | `ghcr.io/kafbat/kafka-ui` | ingest | UI Kafka | kafka |
| `nifi` | `apache/nifi` 2.x (≥ bản có `PutIcebergRecord`) | ingest | Ingest | kafka, lakekeeper, postgres |
| `airflow-init` | tự build từ `apache/airflow:3.x` | orchestration | Migrate DB, tạo admin | postgres |
| `airflow-apiserver`, `-scheduler`, `-dag-processor`, `-triggerer` | (cùng image) | orchestration | Airflow LocalExecutor | airflow-init, trino |
| `superset-init`, `superset` | tự build từ `apache/superset` + driver Trino | bi | BI | postgres, redis, trino |
| `elasticsearch` | `elasticsearch:8.x` 🔧 (theo bản OM hỗ trợ) | catalog **và** observability | Search của OM + log | — |
| `es-init` | `curlimages/curl` (job) | catalog, observability | ILM `logs-*`, user/role | elasticsearch |
| `openmetadata-migrate`, `openmetadata` | `openmetadata/server` 2.0.x 🔧 | catalog | Catalog | postgres, elasticsearch |
| `openmetadata-ingestion` | `openmetadata/ingestion` (cùng bản) | catalog | Airflow riêng của OM | postgres, openmetadata |
| `prometheus`, `grafana` | `prom/prometheus` 3.x, `grafana/grafana` | observability | Metrics | — |
| `cadvisor`, `node-exporter`, `postgres-exporter` | | observability | Metrics container / máy / PG | — |
| `filebeat`, `kibana` | `elastic/filebeat`, `kibana` (cùng bản ES) | observability | Log | elasticsearch |
| `spark-master`, `spark-worker` | tự build `apache/spark` 3.5 + Iceberg runtime | spark | Tuỳ chọn | lakekeeper |

Job (`*-init`, `*-migrate`) chạy một lần mỗi khi `up`, xong thì thoát. Service khác chờ job bằng `depends_on: condition: service_completed_successfully`.

## 3. Thứ tự khởi động

```mermaid
flowchart LR
  PG["postgres"] --> PGI["pg-init"]
  MN["minio"] --> MNI["minio-init"]
  PGI --> LKM["lakekeeper-migrate"] --> LK["lakekeeper"] --> LKI["lakekeeper-init"]
  MNI --> LKI
  LKI --> TR["trino"]
  PGI --> AFI["airflow-init"] --> AF["airflow-*"]
  TR --> AF
  PGI --> SSI["superset-init"] --> SS["superset"]
  TR --> SSI
  PGI --> NF["nifi"]
  KF["kafka"] --> NF
  LKI --> NF
  ES["elasticsearch"] --> ESI["es-init"]
  PGI --> OMM["openmetadata-migrate"]
  ESI --> OMM --> OM["openmetadata"] --> OMI["om-ingestion"]
  ESI --> FB["filebeat"]
  ESI --> KB["kibana"]
```

Mọi service dài hạn đều có `healthcheck`. `depends_on` dùng `service_healthy` (với service) và `service_completed_successfully` (với job).

## 4. Định tuyến và cổng

Truy cập qua tunnel `-L 8080:localhost:80`:

| URL | Service:cổng trong network | Đăng nhập giai đoạn 1 |
|---|---|---|
| `http://traefik.localhost:8080` | traefik dashboard | — |
| `http://minio.localhost:8080` | minio:9001 (console) | root MinIO |
| `http://lakekeeper.localhost:8080` | lakekeeper:8181 (UI) | không xác thực |
| `http://trino.localhost:8080` | trino:8080 (UI) | tên tuỳ ý (chưa bật xác thực) |
| `http://kafka.localhost:8080` | kafka-ui:8080 | user/pass trong `.env` |
| `http://nifi.localhost:8080` | nifi:8443 (**HTTPS** phía sau) | single-user NiFi |
| `http://airflow.localhost:8080` | airflow-apiserver:8080 | admin trong `.env` |
| `http://superset.localhost:8080` | superset:8088 | admin trong `.env` |
| `http://openmetadata.localhost:8080` | openmetadata:8585 | admin OM |
| `http://om-airflow.localhost:8080` | openmetadata-ingestion:8080 | admin trong `.env` |
| `http://grafana.localhost:8080` | grafana:3000 | admin trong `.env` |
| `http://kibana.localhost:8080` | kibana:5601 | user `elastic` |
| `http://prometheus.localhost:8080` | prometheus:9090 | — |
| `http://spark.localhost:8080` | spark-master:8080 | — |

Cổng mở thẳng ra host (đều `127.0.0.1`), cho client không đi qua HTTP proxy:

| Cổng host | Đích | Dùng cho |
|---|---|---|
| 5432 | postgres | DBeaver, `psql` |
| 8085 | trino:8080 | DBeaver/JDBC, CLI `trino` |
| 9000 | minio:9000 | `mc`, `aws s3` từ laptop |
| 9094 | kafka (listener EXTERNAL) | 🔧 producer bên ngoài — địa chỉ advertise chốt sau họp |

🔧 **HTTP hay HTTPS ở Traefik?** Chrome và Firefox coi `*.localhost` là ngữ cảnh an toàn, nên cookie `Secure` của NiFi vẫn chạy qua HTTP. Safari có thể không, vì cụm tham chiếu từng gặp lỗi chứng chỉ trên Safari. Giai đoạn 1 đề xuất HTTP. Nếu ai trong nhóm dùng Safari mà NiFi không đăng nhập được, thì bật TLS ở Traefik bằng chứng chỉ tự ký và dùng tunnel `-L 8443:localhost:443`.

## 5. PostgreSQL

Một instance, `pg-init` chạy file SQL **idempotent** (tạo nếu chưa có) mỗi lần `up`. Không dùng `docker-entrypoint-initdb.d`, vì thư mục đó chỉ chạy khi volume còn trống: thêm app sau sẽ không được tạo.

| Database | Role (owner) | Extension | `CONNECTION LIMIT` | App |
|---|---|---|---|---|
| `lakekeeper` | `lakekeeper` | — | 50 | Lakekeeper |
| `airflow` | `airflow` | — | 100 | Airflow |
| `superset` | `superset` | — | 30 | Superset |
| `openmetadata` | `openmetadata` | `pgcrypto` 🔧 (theo yêu cầu bản OM) | 50 | OM server |
| `om_airflow` | `om_airflow` | — | 50 | OM ingestion |
| `nifi` | `nifi` | — | 30 | Checkpoint, nhật ký luồng |
| `serving` | `serving` | `vector` | 30 | Chatbot (tạo sẵn, chưa ai dùng) |

- Superuser `postgres` chỉ dùng cho `pg-init`. App nào dùng user của app đó, mật khẩu riêng trong `.env`.
- `pg_hba`: chỉ cho mạng Docker. `max_connections = 500`, `shared_buffers = 512MB`.

## 6. MinIO

| Bucket | Dùng cho | Ghi chú |
|---|---|---|
| `warehouse` | Iceberg (mọi bảng bronze/silver/gold) | Lakekeeper quản lý đường dẫn |
| `landing` | File thô — phương án dự phòng của QĐ-002, file người dùng tải lên | |
| `airflow-logs` | 🔧 remote logging Airflow (tuỳ chọn) | |
| `backup` | Dump PG, export flow NiFi | |

| User MinIO | Policy | Dùng bởi |
|---|---|---|
| `lakekeeper` | RW `warehouse` + quyền `sts:AssumeRole` | Lakekeeper cấp credential tạm cho NiFi/Trino/Spark |
| `spark` | RW `warehouse`, `landing` | Dự phòng nếu vended credentials trục trặc |
| `backup` | RW `backup` | Script sao lưu |

## 7. Lakekeeper + Iceberg

- `lakekeeper-init` gọi `POST /management/v1/bootstrap`, rồi tạo warehouse `lakehouse`:
  - storage `s3`, flavor `minio`, endpoint `http://minio:9000`, path-style, region `us-east-1`;
  - **STS bật** (vended credentials, bắt buộc cho NiFi);
  - credential là user `lakekeeper`.
- Tạo sẵn 3 namespace `bronze`, `silver`, `gold`. Script kiểm trước khi tạo, nên chạy lại không lỗi.
- Không bật xác thực (`LAKEKEEPER__AUTHZ_BACKEND=allowall`). Chỉ truy cập được trong network Docker và qua Traefik.
- `LAKEKEEPER__PG_ENCRYPTION_KEY` lấy từ `.env`. **Mất khoá này là mất warehouse**, nên phải sao lưu.

## 8. Trino

- 1 node (coordinator kiêm worker). `-Xmx3G`, `query.max-memory-per-node=1.5GB`, giới hạn `cpus: 3`.
- Catalog:
  - `iceberg`: `iceberg.catalog.type=rest`, `iceberg.rest-catalog.uri=http://lakekeeper:8181/catalog`, `iceberg.rest-catalog.warehouse=lakehouse`, `iceberg.rest-catalog.vended-credentials-enabled=true`, `fs.native-s3.enabled=true`, `s3.endpoint=http://minio:9000`, `s3.path-style-access=true`.
  - `tpch`: dữ liệu mẫu sinh sẵn, dùng cho bài kiểm và để team thử.
  - 🔧 `postgres_nifi` (tuỳ chọn): đọc bảng checkpoint/nhật ký của NiFi.
- Giai đoạn 1 chưa bật xác thực, `access-control` để mặc định (cho phép tất cả). User và `rules.json` theo vai trò làm ở P7, khi bên chatbot cần.

## 9. Kafka

- KRaft 1 node, `apache/kafka` (không dùng Bitnami).
- Listener:
  - `INTERNAL://kafka:9092`: các container dùng;
  - `CONTROLLER://:9093`;
  - `EXTERNAL://${KAFKA_EXTERNAL_HOST}:9094`: 🔧 chốt sau buổi họp, tuỳ producer đặt ở đâu.
- Mặc định chống đầy đĩa:
  - `log.retention.hours=72`;
  - `log.retention.bytes=1073741824` (1 GB mỗi partition);
  - `auto.create.topics.enable=false` (tạo topic có chủ đích, qua Kafka UI hoặc script);
  - `num.partitions=3`, `default.replication.factor=1`.
- Metrics: JMX exporter java agent gắn vào broker, cổng 7071.

## 10. NiFi

- `apache/nifi` 2.x, single-user (user/pass trong `.env`, mật khẩu ≥ 12 ký tự). Phía sau là HTTPS tự ký, Traefik gọi vào với `insecureSkipVerify`.
- `NIFI_WEB_PROXY_HOST=nifi.localhost:8080` để NiFi chấp nhận request đi qua proxy.
- Heap `2g`, giới hạn container 3 GB, `cpus: 2`.
- Mỗi repo một **named volume** (không symlink): `flowfile_repository`, `content_repository`, `provenance_repository`, `database_repository`, `state`, `conf`, `logs`.
- `nifi.content.repository.archive.max.retention.period=6 hours`, `archive.max.usage.percentage=20%`.
- Driver JDBC: volume `/opt/nifi/jdbc`, có sẵn driver PostgreSQL. Driver của các nguồn khác thêm sau khi họp chốt DB nguồn.
- Core chỉ yêu cầu: NiFi lên được và kết nối được tới Kafka, Lakekeeper, PG. POC `PutIcebergRecord` là bước đầu của P2 ([QĐ-002](quyet-dinh/002-nifi-ghi-thang-iceberg.md)).

## 11. Airflow + dbt

- Image tự build từ `apache/airflow:3.x-python3.12`, thêm:
  - `apache-airflow-providers-trino`, `apache-airflow-providers-fab` (quản lý user, sau này OIDC);
  - dbt-trino cài trong **venv riêng** `/opt/dbt-venv`, để không xung đột thư viện với Airflow.
- `LocalExecutor`, `parallelism=16`. Bốn service: `apiserver`, `scheduler`, `dag-processor`, `triggerer`.
- Mount từ repo:
  - `airflow/dags/` → `/opt/airflow/dags`: **chỗ của teammate**;
  - `dbt/` → `/opt/dbt`: dự án dbt, `profiles.yml` lấy kết nối Trino từ biến môi trường.
- Connection `trino_default` khai bằng biến môi trường `AIRFLOW_CONN_TRINO_DEFAULT`.
- Metrics: StatsD → `statsd-exporter` → Prometheus.

## 12. Superset

- Image tự build từ `apache/superset`, thêm `trino` (SQLAlchemy) và `psycopg2`.
- Metadata DB là PG `superset`, cache Redis DB 1.
- `superset-init` làm: `db upgrade`, tạo admin, `init`, rồi **đăng ký sẵn database Trino** `trino://trino@trino:8080/iceberg`.

## 13. Elasticsearch + OpenMetadata

- ES 1 node, `xpack.security.enabled=true`, heap 1,5 GB, `ulimits nofile 65536`.
- `es-init` làm:
  - ILM `logs-7d`: xoá sau 7 ngày;
  - index template `logs-*`;
  - user `openmetadata` (quyền trên index của OM), user `filebeat` (ghi `logs-*`), user `kibana_system`.
- OpenMetadata server 2.0.x 🔧: DB `openmetadata`, ES qua user `openmetadata`.
  - **Tự sinh** Fernet key và cặp khoá RSA ký JWT bằng `scripts/tao-env.sh`. Không dùng khoá mặc định có trong compose mẫu (khoá đó công khai).
- OpenMetadata ingestion: Airflow riêng của OM, DB `om_airflow`. Sau khi lên sẽ tạo sẵn service kết nối Trino để bài kiểm có metadata để quét.
- Chỉ bật metadata ingestion. Profiler và data quality chưa bật.

## 14. Observability

| Nguồn metrics | Cách lấy |
|---|---|
| Container (CPU/RAM/IO) | cAdvisor |
| Máy chủ | node-exporter |
| PostgreSQL | postgres-exporter |
| Kafka | JMX exporter agent |
| Trino | endpoint `/metrics` (OpenMetrics) |
| MinIO | `/minio/v2/metrics/cluster` (`MINIO_PROMETHEUS_AUTH_TYPE=public`, chỉ trong network) |
| Lakekeeper | endpoint metrics có sẵn |
| Airflow | statsd-exporter |
| NiFi | 🔧 endpoint Prometheus của NiFi 2.x cần xác thực; làm sau |
| Traefik | metrics có sẵn |

- Prometheus: retention 15 ngày, tối đa 10 GB.
- Grafana: provision sẵn datasource Prometheus + Elasticsearch, kèm vài dashboard cộng đồng (cAdvisor, node, PG, Kafka).
- Filebeat autodiscover Docker → `logs-*` (giữ tên container, service compose). Kibana có sẵn data view `logs-*`.

🔧 Phần này trong hình phác ban đầu thuộc xuan_kien. Đề xuất: mình dựng nền (thu thập metrics và log, datasource), còn xuan_kien làm dashboard và cảnh báo.

## 15. Spark (tuỳ chọn)

- Image tự build `apache/spark:3.5.x` + `iceberg-spark-runtime-3.5` + `iceberg-aws-bundle`.
- `spark-defaults.conf`: catalog `lakehouse` kiểu REST trỏ Lakekeeper, vended credentials.
- Master 512 MB; worker 3 GB, `cpus: 2`. Không bật mặc định (`make up` bỏ qua profile `spark`).

## 16. Tài nguyên (trần `mem_limit`, không phải mức dùng thực tế)

| Nhóm | Trần RAM |
|---|---|
| core (traefik, postgres, redis, minio, lakekeeper, trino) | ~8 GB (Trino 4, PG 2) |
| ingest (kafka, kafka-ui, nifi) | ~5 GB |
| orchestration (airflow ×4) | ~4 GB |
| bi (superset) | ~1,5 GB |
| catalog (ES, OM, OM ingestion) | ~7 GB |
| observability | ~3 GB |
| **Tổng (không Spark)** | **~28 GB / 43 GB**, chừa ~15 GB cho OS + page cache |
| spark | +3,5 GB |

CPU 8 vCPU sẽ bị chia chồng nhau. Trần `cpus` đặt cho các service nặng: Trino 3, NiFi 2, ES 2, Spark worker 2.

**Giới hạn đĩa** (một phân vùng `/` dùng chung với OS):

| Thành phần | Giới hạn |
|---|---|
| Log container | 50 MB × 3 |
| Kafka | 1 GB mỗi partition, 72 giờ |
| NiFi archive | 20 %, 6 giờ |
| Log trong ES | 7 ngày |
| Prometheus | 10 GB |

Iceberg cần bảo trì định kỳ (expire snapshot, optimize). Đây là DAG mẫu do mình cung cấp, team chỉnh theo bảng thật.

## 17. Bí mật

- `scripts/tao-env.sh` sao `.env.example` thành `.env` và **tự sinh** mọi mật khẩu và khoá bằng `openssl rand`:
  - mật khẩu PG từng app, MinIO, ES;
  - Lakekeeper encryption key;
  - Airflow fernet và secret key, Superset `SECRET_KEY`;
  - NiFi single-user, OM Fernet, cặp RSA cho OM (đặt trong `secrets/`).
- `.env` và `secrets/` có `chmod 600` và nằm trong `.gitignore`. Chạy lại script **không ghi đè** giá trị đã có.
- **Sao lưu** `.env` và `secrets/`. Mất các khoá mã hoá thì dữ liệu trong Lakekeeper và OM không dùng lại được.

## 18. Cấu trúc repo

```
lakehouse/
├── docker-compose.yml          # chỉ gồm include: các file trong compose/
├── compose/                    # core.yml ingest.yml orchestration.yml bi.yml catalog.yml observability.yml spark.yml
├── services/<service>/         # cấu hình, Dockerfile, script init của từng service
├── airflow/dags/               # ← teammate: DAG
├── dbt/                        # ← teammate: dự án dbt (có model mẫu smoke)
├── nifi/flows/                 # ← teammate: flow export (JSON)
├── scripts/
│   ├── tao-env.sh
│   ├── kiem-tra/               # smoke test từng bước + toàn hệ thống
│   └── server/                 # cài Docker (quản trị chạy)
├── .env.example  Makefile  README.md
└── docs/
```

`Makefile`:

| Lệnh | Tác dụng |
|---|---|
| `make env` | Tạo `.env` |
| `make up` | Bật mọi profile trừ spark |
| `make up p=core` | Bật một profile |
| `make ps` | Xem trạng thái |
| `make logs s=<service>` | Xem log một service |
| `make test` | Smoke test toàn hệ thống |
| `make down` | Tắt, giữ dữ liệu |
| `make clean` | Xoá cả volume, hỏi xác nhận |

## 19. Thế nào là "thông suốt" — `make test`

| # | Kiểm | Chứng minh |
|---|---|---|
| 1 | Mọi container `healthy`, mọi job `exited 0` | Hệ thống lên được |
| 2 | Từng role đăng nhập được DB của mình; role A **không** vào được DB của role B | Tách quyền PG |
| 3 | Trino: `CREATE TABLE iceberg.bronze.smoke AS SELECT * FROM tpch.tiny.nation`, đọc lại đủ 25 dòng | Trino ↔ Lakekeeper ↔ MinIO |
| 4 | Lakekeeper API liệt kê thấy bảng; MinIO có file Parquet dưới `warehouse/` | Catalog và lưu trữ khớp nhau |
| 5 | Kafka: tạo topic `smoke`, gửi rồi nhận lại được 1 bản ghi | Kafka |
| 6 | NiFi API trả về; từ container NiFi gọi được `kafka:9092`, `lakekeeper:8181`, `postgres:5432` | NiFi nối được tới đích |
| 7 | Airflow: trigger DAG `smoke_lakehouse` (dbt-trino build `silver.smoke` từ `bronze.smoke`), DAG thành công | Airflow ↔ dbt ↔ Trino |
| 8 | Superset API: test connection tới Trino OK; truy vấn `silver.smoke` có số | BI ↔ lakehouse |
| 9 | OpenMetadata: chạy ingestion Trino, API tìm thấy `bronze.smoke`, `silver.smoke` | Catalog quét được lakehouse |
| 10 | Prometheus: mọi target `up`. ES: `logs-*` có log của từng container trong 5 phút gần nhất | Quan sát |
| 11 | Mọi URL ở mục 4 trả 200/302 qua Traefik | Lối vào UI |
| 12 | `make down && make up`, chạy lại #3, bảng vẫn còn | Dữ liệu bền qua restart |

Bài kiểm chạy xong tự dọn bảng/topic `smoke`.

## 20. Thứ tự build

Mỗi bước xong khi phần tương ứng của `make test` đạt. B0–B3 chạy thử được trên laptop 16 GB trước khi server có Docker.

| Bước | Nội dung | Kiểm |
|---|---|---|
| B0 | Khung repo, `tao-env.sh`, Makefile, Traefik, PostgreSQL + pg-init, Redis, MinIO + init; chốt tag image | #1, #2 |
| B1 | Lakekeeper (migrate, init), Trino | #3, #4, #12 |
| B2 | Kafka, Kafka UI, NiFi; **POC NiFi → Iceberg** | #5, #6, POC QĐ-002 |
| B3 | Airflow + dbt + DAG smoke + DAG bảo trì Iceberg | #7 |
| B4 | Superset | #8 |
| B5 | Elasticsearch, OpenMetadata, ingestion | #9 |
| B6 | Observability | #10, #11 |
| B7 | Spark (nếu chốt dựng) | Spark đọc `bronze.smoke` |

## 21. Cần chốt trước khi build

1. 🔧 Observability: mình dựng nền, xuan_kien làm dashboard và cảnh báo — đúng chưa?
2. 🔧 Traefik HTTP (đề xuất) hay HTTPS tự ký ngay từ đầu (nếu nhóm có người dùng Safari)?
3. 🔧 Có mở cổng `127.0.0.1` cho PG/Trino/MinIO (dùng DBeaver qua tunnel) không?
4. 🔧 Spark: dựng ở B7 hay để khi có người cần?
5. 🔧 MinIO: ghim bản cuối có image hay đổi sang S3 khác (SeaweedFS/Garage)? Điều kiện bắt buộc là có STS cho vended credentials.
6. Sau họp 01/12: Kafka EXTERNAL listener, loại DB nguồn, driver JDBC cho NiFi.
