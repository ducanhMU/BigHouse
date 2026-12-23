"""Amazon Reviews 2023: bronze.amazon__item_metadata -> silver.ecom__products, ecom__category_map (catalog của shop);
bronze.amazon__reviews -> silver.ecom__reviews (market EXT, đọc tăng dần) (data_design/03).

Chạy khi NiFi nạp file Amazon mới (Asset bronze). Lần đầu ~5 triệu review: nên chạy tay với --lam-lai nếu cần làm lại.
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset

BRONZE = ["amazon__item_metadata", "amazon__reviews"]
SILVER = ["ecom__products", "ecom__category_map", "ecom__reviews"]

with DAG(
    dag_id="ecom__silver__amazon",
    schedule=(Asset("iceberg://lakehouse/bronze/amazon__item_metadata") | Asset("iceberg://lakehouse/bronze/amazon__reviews")),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "silver", "amazon", "text"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    SparkSubmitOperator(
        task_id="silver_amazon",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_silver__amazon.py",
        application_args=["--target-schema", "silver"],
        name="ecom_silver__amazon",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.memory": "3g", "spark.sql.shuffle.partitions": "32"},
        inlets=[Asset(f"iceberg://lakehouse/bronze/{t}") for t in BRONZE],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER],
    )
