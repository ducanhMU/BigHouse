# Spark (engine xử lý)

**Vai trò:** job nặng — bronze → silver (dedupe, `MERGE`), bảo trì bảng Iceberg, backfill, ML. [QĐ-005](../../docs/quyet-dinh/005-spark-va-trino-chia-vai.md).
**Phụ thuộc:** lakekeeper, object-storage.  **Ai dùng:** Airflow (`SparkSubmitOperator`), `lh spark-submit`.

## Truy cập
| Cổng | Dùng để |
|---|---|
| 8090 | Spark master UI: worker, ứng dụng đang chạy |
| 18080 | History Server: xem lại job đã chạy (stage chậm, skew, spill) |
| `spark://spark-master:7077` | Gửi job (trong network) |

## Cấu hình
| File | Ý nghĩa |
|---|---|
| `Dockerfile` | `apache/spark` + Iceberg runtime + AWS bundle + hadoop-aws (jar đóng sẵn) |
| `conf/spark-defaults.conf` | Catalog `iceberg` → Lakekeeper (vended credentials), event log `s3a://spark-events/logs/`, metrics, tài nguyên mặc định mỗi job (2 core, executor 2 GB) |
| `conf/metrics.properties` | Xuất metrics cho Prometheus |
| `compose.yml` | Worker 3 core / 4 GB |

Cùng thư mục `conf/` được mount vào Airflow cho driver (client mode).

## Mở rộng
- **Thêm worker:** `docker compose up -d --scale spark-worker=2` (cân RAM server).
- **Thêm jar:** thêm vào vòng tải trong `Dockerfile` **và** `infra/airflow/Dockerfile` (driver cần cùng jar), `make build`.

## Sự cố thường gặp
| Triệu chứng | Xử lý |
|---|---|
| Job treo `WAITING` | Hết core: xem master UI 8090; giảm `spark.cores.max` của job |
| `path must be absolute` (S3A) | Không dùng gốc bucket làm đường dẫn; dùng thư mục con |
