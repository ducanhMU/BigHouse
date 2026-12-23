"""Sự kiện GA4 (4 thị trường): bronze.web__ga4_events -> silver.ecom__events, ecom__event_items, ecom__event_receipts,
ecom__sessions (data_design/02 §6). Đọc tăng dần, PR-12 chỉ chèn bản đầu, tính lại phiên bị chạm.

Hằng giờ, sau DAG shop (phút 25).
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset

BRONZE = ["web__ga4_events"]
SILVER = ["ecom__events", "ecom__event_items", "ecom__event_receipts", "ecom__sessions"]

with DAG(
    dag_id="ecom__silver__events",
    schedule="25 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "silver", "events", "funnel"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    SparkSubmitOperator(
        task_id="silver_events",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_silver__events.py",
        application_args=["--target-schema", "silver"],
        name="ecom_silver__events",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.memory": "3g", "spark.sql.shuffle.partitions": "32"},
        inlets=[Asset(f"iceberg://lakehouse/bronze/{t}") for t in BRONZE],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER],
    )
