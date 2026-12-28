"""Tỷ giá: bronze.ecb__fx_daily (+ seed ref__vnd_usd_monthly) -> silver.ecom__fx_rates (data_design/01 §4).

Chạy khi NiFi nạp xong file ECB (Asset bronze). Bước dbt_seed nạp seed (ref__vnd_usd_monthly, ref__amazon_category_l1, ref__vn_provinces, ecom__markets) vào
silver trước; job Amazon và shop cũng đọc các seed này.
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

BRONZE = ["ecb__fx_daily"]
SILVER = ["ecom__fx_rates"]

with DAG(
    dag_id="ecom__silver__ref",
    schedule=(Asset("iceberg://lakehouse/bronze/ecb__fx_daily")),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "silver", "fx"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    seed = BashOperator(
        task_id="dbt_seed",
        bash_command="/opt/dbt-venv/bin/dbt seed --project-dir $DBT_PROJECT_DIR",
        pool="trino",
        outlets=[Asset("iceberg://lakehouse/silver/ref__amazon_category_l1"), Asset("iceberg://lakehouse/silver/ref__vnd_usd_monthly")],
    )
    spark = SparkSubmitOperator(
        task_id="silver_fx_rates",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_silver__ref.py",
        application_args=["--target-schema", "silver"],
        name="ecom_silver__ref",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.memory": "2g", "spark.sql.shuffle.partitions": "8"},
        inlets=[Asset(f"iceberg://lakehouse/bronze/{t}") for t in BRONZE],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER],
    )
    seed >> spark
