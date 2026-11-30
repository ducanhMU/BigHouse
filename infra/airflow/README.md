# Airflow 3 (điều phối)

**Vai trò:** lên lịch và chạy DAG: Spark (client mode), dbt-trino, SQL trên Trino. LocalExecutor.
**Phụ thuộc:** postgres (DB `airflow`), trino, spark-master.  **Ai dùng:** nhóm data flow (DAG), NiFi (phát Asset event), chatbot agent vận hành (Viewer).

## Truy cập
| Cổng | Dùng để | Đăng nhập |
|---|---|---|
| 8081 | Web UI + REST API v2 | `AIRFLOW_ADMIN_USER`; user dịch vụ `nifi` (Op), `serving_ops` (Viewer) |

## Hạ tầng cấp sẵn cho DAG
| Thứ | Giá trị |
|---|---|
| Connection `trino_default` | user `etl`, HTTPS, catalog `iceberg` |
| Connection `spark_default` | `spark://spark-master:7077` |
| Pool `spark` | 2 slot — mọi `SparkSubmitOperator` đặt `pool="spark"` |
| dbt | `/opt/dbt-venv/bin/dbt`, project `/opt/airflow/dbt` (biến `DBT_PROJECT_DIR`) |
| Mount | `data_flow/lakehouse/dags` → `/opt/airflow/dags`; `spark_jobs` → `/opt/airflow/spark_jobs`; `dbt` → `/opt/airflow/dbt` |
| Metrics | StatsD → `statsd-exporter` → Grafana dashboard **Job** |

## Cấu hình
| File | Ý nghĩa |
|---|---|
| `Dockerfile` | + Java 17, pyspark (khớp cụm Spark), jar Iceberg, dbt-trino trong venv riêng |
| `requirements.txt` | Provider thêm. **Cần thư viện mới: mở issue**, không cài tay trong container |
| `init.sh` | Migrate DB, tạo user, pool |

DAG mới mặc định **tạm dừng** (`DAGS_ARE_PAUSED_AT_CREATION`) — bật trên UI khi sẵn sàng.

## Sự cố thường gặp
| Triệu chứng | Xử lý |
|---|---|
| DAG không hiện | `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| Task Spark lỗi `Connection refused` tới driver | Driver lắng nghe ở hostname `airflow-scheduler` — không đổi `hostname`/`SPARK_LOCAL_HOSTNAME` |
