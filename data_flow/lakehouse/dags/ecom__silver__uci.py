"""UCI Online Retail II (UK): bronze.uci_retail__invoices -> silver.ecom__customers, ecom__products, ecom__category_map,
ecom__orders, ecom__order_items, ecom__returns (data_design/01 §2, 04 §3). Đọc lại toàn bộ mỗi lần (nguồn lịch sử).

Chạy khi NiFi nạp file UCI mới (Asset bronze). Cần silver.ecom__fx_rates (DAG ecom__silver__ref).
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset

BRONZE = ["uci_retail__invoices"]
SILVER = ["ecom__customers", "ecom__products", "ecom__category_map", "ecom__orders", "ecom__order_items", "ecom__returns"]

with DAG(
    dag_id="ecom__silver__uci",
    schedule=(Asset("iceberg://lakehouse/bronze/uci_retail__invoices")),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "silver", "uci"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    SparkSubmitOperator(
        task_id="silver_uci",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_silver__uci.py",
        application_args=["--target-schema", "silver"],
        name="ecom_silver__uci",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.memory": "2g", "spark.sql.shuffle.partitions": "16"},
        inlets=[Asset(f"iceberg://lakehouse/bronze/{t}") for t in BRONZE],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER],
    )
