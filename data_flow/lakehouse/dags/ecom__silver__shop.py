"""Nền tảng shop (VN, US): bronze.shop__* (NiFi INCREMENTAL) + bronze.shop__order_status_events (Kafka) -> silver
ecom__customers, ecom__orders, ecom__order_items, ecom__payments, ecom__returns, ecom__reviews, ecom__sellers,
ecom__order_status_history (data_design/01 §3, 02 §6.4). Đọc tăng dần theo _ingest_ts (silver._checkpoint).

Hằng giờ (data_design/00 §9): NiFi phát Asset mỗi lô vài phút, chạy theo Asset sẽ quá dày.
Cần ecom__fx_rates và ecom__products Amazon (DAG ecom__silver__ref, ecom__silver__amazon).
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset

BRONZE = ["shop__customers", "shop__orders", "shop__order_lines", "shop__returns", "shop__reviews", "shop__order_status_events"]
SILVER = ["ecom__customers", "ecom__orders", "ecom__order_items", "ecom__payments", "ecom__returns", "ecom__reviews", "ecom__sellers", "ecom__order_status_history"]

with DAG(
    dag_id="ecom__silver__shop",
    schedule="10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "silver", "shop"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    SparkSubmitOperator(
        task_id="silver_shop",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_silver__shop.py",
        application_args=["--target-schema", "silver"],
        name="ecom_silver__shop",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.memory": "2g", "spark.sql.shuffle.partitions": "16"},
        inlets=[Asset(f"iceberg://lakehouse/bronze/{t}") for t in BRONZE],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER],
    )
