# Thêm DAG Airflow

1. Tạo `data_flow/lakehouse/dags/<vùng>__<miền>__<việc>.py` (mẫu: `infra__smoke__lakehouse.py`).
2. Dùng sẵn: conn `trino_default` (SQL), `spark_default` + `pool="spark"` (Spark), lệnh dbt `/opt/dbt-venv/bin/dbt ... --project-dir $DBT_PROJECT_DIR`.
3. Chạy theo dữ liệu mới thay vì đoán giờ: `schedule=[Asset("iceberg://lakehouse/bronze/<bảng>")]`; bảng mình ghi khai `outlets=[Asset(...)]`.
4. Quy tắc: không gọi DB/API/`Variable.get` ở top-level; có `retries`; mỗi bảng một DAG ghi.
5. PR → merge `main` → trên server `git pull` trong `/opt/lakehouse` (bằng root) → sau ít giây DAG xuất hiện (tạm dừng) → bật trên UI.

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG, Asset
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG("lakehouse__sales__silver_orders", schedule=[Asset("iceberg://lakehouse/bronze/crm__orders")],
         start_date=datetime(2026, 1, 1), catchup=False, tags=["thu_hien"],
         default_args={"retries": 2, "retry_delay": timedelta(minutes=1)}):
    SparkSubmitOperator(task_id="silver_orders", conn_id="spark_default", pool="spark",
                        application="/opt/airflow/spark_jobs/silver_sales_orders.py",
                        outlets=[Asset("iceberg://lakehouse/silver/sales__orders")])
```
Lỗi import: `sudo lh logs airflow-dag-processor --since 10m`.
