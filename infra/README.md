# infra/ — Nền tảng

**Phụ trách:** duc_anh. Các vùng khác (`data_flow/`, `observability/`, `serving_system/`) đặt nội dung vào, engine ở đây tự nạp. Cần thay đổi trong `infra/` thì mở issue "Yêu cầu hạ tầng" hoặc PR.

## Thành phần

| Thư mục | Service | Nhóm (profile) | Vai trò |
|---|---|---|---|
| [postgres/](postgres/) | `postgres`, job `pg-init` | core | DB dùng chung: mỗi app 1 DB + 1 role |
| [redis/](redis/) | `redis` | core | Cache Superset |
| [object-storage/](object-storage/) | `object-storage` (Silo), job `object-storage-init` | core | S3 + STS: bucket `warehouse`, `landing`, `spark-events`, `backup` |
| [lakekeeper/](lakekeeper/) | `lakekeeper`, job `lakekeeper-migrate`, `lakekeeper-init` | core | Iceberg REST catalog, cấp credential tạm |
| [trino/](trino/) | `trino`, job `trino-auth-init`, `trino-init` | core | Engine truy vấn; xác thực + phân quyền |
| [spark/](spark/) | `spark-master`, `spark-worker`, `spark-history` | core | Engine xử lý |
| [monitoring/](monitoring/) | `prometheus`, `grafana`, `cadvisor`, `node-exporter`, `statsd-exporter`, `filebeat` | observability | Metrics, dashboard, thu log |
| [elasticsearch/](elasticsearch/) | `elasticsearch`, job `es-init` | observability, catalog | Kho log + search của OpenMetadata |
| [airflow/](airflow/) | `airflow-apiserver`, `-scheduler`, `-dag-processor`, `-triggerer`, job `airflow-init` | orchestration | Điều phối, chạy Spark/dbt |
| [kafka/](kafka/) | `kafka`, `kafka-ui` | ingest | Streaming |
| [nifi/](nifi/) | `nifi`, job `nifi-jdbc-init` | ingest | Ingest nguồn → bronze |
| [superset/](superset/) | `superset`, job `superset-init` | bi | BI |
| [openmetadata/](openmetadata/) | `openmetadata`, `openmetadata-ingestion`, job `-migrate`, `-init`, `-register` | catalog | Catalog, lineage, điều khiển ingestion |
| [scripts/](scripts/) | — | — | `tao-env.sh`, kiểm tra, cài đặt server, lệnh `lh` |

Phiên bản image ghim trong `.env.example`. Thứ tự khởi động do `depends_on` lo; mọi job `*-init` idempotent, chạy lại không tạo trùng.

## Cổng (chỉ mở trên 127.0.0.1 — truy cập qua ssh tunnel)

Cách mở tunnel từ laptop: [docs/huong-dan/truy-cap-giao-dien.md](../docs/huong-dan/truy-cap-giao-dien.md).

| Cổng | Giao diện / dịch vụ | Đăng nhập (biến trong `.env`) |
|---|---|---|
| 8081 | Airflow — http://localhost:8081 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| 8088 | Superset — http://localhost:8088 | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| 8585 | OpenMetadata — http://localhost:8585 | `admin@open-metadata.org` / `OM_ADMIN_PASSWORD` |
| 3000 | Grafana — http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| 8080 | Trino Web UI — http://localhost:8080 | user Trino / mật khẩu (vd `admin` / `TRINO_ADMIN_PASSWORD`) |
| 8443 | Trino JDBC/CLI (HTTPS tự ký) | như trên; JDBC thêm `SSL=true&SSLVerification=NONE` |
| 8090 | Spark master — http://localhost:8090 | — |
| 18080 | Spark History — http://localhost:18080 | — |
| 8082 | Kafka UI (chỉ xem) — http://localhost:8082 | `KAFKA_UI_USER` / `KAFKA_UI_PASSWORD` |
| 9094 | Kafka listener cho producer ngoài Docker | — |
| 8444 | NiFi — https://localhost:8444/nifi | `NIFI_USERNAME` / `NIFI_PASSWORD` |
| 9001 | Object storage console — http://localhost:9001 | `S3_ROOT_USER` / `S3_ROOT_PASSWORD` |
| 9000 | S3 API | access key theo user |
| 8181 | Lakekeeper UI + API — http://localhost:8181/ui | không xác thực (gđ 1) |
| 9090 | Prometheus — http://localhost:9090 | — |
| 8083 | Airflow của OpenMetadata — http://localhost:8083 | `OM_AIRFLOW_USER` / `OM_AIRFLOW_PASSWORD` |
| 5432 | PostgreSQL | user theo app |

Trong network Docker (service gọi nhau): `postgres:5432`, `object-storage:9000`, `lakekeeper:8181`, `trino:8443`, `spark://spark-master:7077`, `kafka:9092`, `elasticsearch:9200`, `openmetadata:8585`, `airflow-apiserver:8080`.

## Quy ước khi thêm / sửa thành phần

1. Mỗi thành phần một thư mục: `compose.yml` + cấu hình + `README.md` (khuôn ở [docs/thiet-ke-ha-tang-core.md §18.2](../docs/thiet-ke-ha-tang-core.md)).
2. Thêm dòng `include` vào `docker-compose.yml` gốc và một dòng vào bảng trên.
3. Mỗi service: `profiles`, `restart: unless-stopped`, `logging` giới hạn, `healthcheck`, `mem_limit`; cổng chỉ bind `${BIND_IP}`.
4. Bí mật: thêm biến `__GEN__` vào `.env.example` (sinh tự động), không ghi cứng trong file.
5. Việc khởi tạo: viết thành job `<tên>-init` idempotent.
6. Thêm bài kiểm vào `scripts/kiem-tra/kiem_tra.py` nếu thành phần có đường dữ liệu mới.

Chi tiết: [docs/huong-dan/them-thanh-phan.md](../docs/huong-dan/them-thanh-phan.md).
