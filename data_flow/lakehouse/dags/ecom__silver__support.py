"""Ticket CSKH, Bitext, manifest generator -> silver.ecom__support_tickets, ecom__support_kb, ecom__generator_runs,
ecom__generator_injected, ecom__generator_ticket_labels (data_design/03 §2–3, 04 §6).

Hằng giờ (phút 40): ticket thả file mỗi 30 giây, chạy theo Asset sẽ quá dày.
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset

BRONZE = ["support__tickets", "bitext__corpus", "generator__manifest"]
SILVER = ["ecom__support_tickets", "ecom__support_kb", "ecom__generator_runs", "ecom__generator_injected", "ecom__generator_ticket_labels"]

with DAG(
    dag_id="ecom__silver__support",
    schedule="40 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "silver", "support", "text"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    SparkSubmitOperator(
        task_id="silver_support",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_silver__support.py",
        application_args=["--target-schema", "silver"],
        name="ecom_silver__support",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.memory": "2g", "spark.sql.shuffle.partitions": "8"},
        inlets=[Asset(f"iceberg://lakehouse/bronze/{t}") for t in BRONZE],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER],
    )
