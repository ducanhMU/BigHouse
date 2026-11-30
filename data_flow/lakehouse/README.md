# lakehouse/ — bronze → silver → gold (thu_hien, luu_ly)

| Thư mục | Mount vào Airflow | Nội dung |
|---|---|---|
| `dags/` | `/opt/airflow/dags` | DAG. Tên `<vùng>__<miền>__<việc>`, có `tags=[owner]` |
| `spark_jobs/` | `/opt/airflow/spark_jobs` | Job PySpark (bronze → silver, bảo trì) |
| `dbt/` | `/opt/airflow/dbt` | Dự án dbt-trino (silver → gold) |

Mẫu có sẵn (của infra, đừng xoá — `make test` dùng):
- `dags/infra__smoke__lakehouse.py`: Trino → Spark `MERGE` → dbt → kiểm tra. **Mẫu tham khảo cho DAG thật.**
- `dags/infra__iceberg__bao_tri.py` + `spark_jobs/iceberg_maintenance.py`: gộp file, xoá snapshot cũ, hằng ngày 02:00.
- `spark_jobs/smoke_bronze_to_silver.py`: mẫu dedupe + `MERGE INTO`.
- `dbt/models/smoke/`: mẫu model gold + test.

Quy tắc viết DAG (bài học cụm tham chiếu):
- **Không** gọi DB/API/`Variable.get` ở top-level file DAG (bị gọi mỗi lần parse).
- Mỗi bảng chỉ **một** DAG ghi. Khai `outlets=[Asset(...)]` cho bảng mình ghi.
- Task Spark đặt `pool="spark"`; task nên có `retries`.
