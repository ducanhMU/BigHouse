"""Kiểm hệ thống thông suốt (do infra cung cấp, chạy bởi `make test`).

trino_bronze  : Trino tạo bronze.smoke từ dữ liệu mẫu tpch
spark_silver  : Spark khử trùng + MERGE INTO silver.smoke          (engine xử lý)
dbt_gold      : dbt-trino build gold.smoke_summary từ silver.smoke  (engine truy vấn)
check_gold    : gold có dữ liệu

Cũng là mẫu tham khảo khi viết DAG thật: dùng conn `trino_default`, `spark_default`, pool `spark`.
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

BRONZE = Asset("iceberg://lakehouse/bronze/smoke")
SILVER = Asset("iceberg://lakehouse/silver/smoke")
GOLD = Asset("iceberg://lakehouse/gold/smoke_summary")

with DAG(
    dag_id="infra__smoke__lakehouse",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["infra", "smoke"],
    doc_md=__doc__,
    # Thử lại khi dịch vụ vừa khởi động lại (vd Trino chưa nạp xong xác thực)
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
) as dag:
    trino_bronze = SQLExecuteQueryOperator(
        task_id="trino_bronze",
        conn_id="trino_default",
        sql="""
            CREATE OR REPLACE TABLE iceberg.bronze.smoke AS
            SELECT o.*,
                   CAST(current_timestamp AS timestamp(6) with time zone) AS _ingest_ts,
                   'tpch' AS _source
            FROM tpch.tiny.orders o
        """,
        outlets=[BRONZE],
    )

    spark_silver = SparkSubmitOperator(
        task_id="spark_silver",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/smoke_bronze_to_silver.py",
        name="smoke_bronze_to_silver",
        pool="spark",
        conf={"spark.cores.max": "1", "spark.executor.memory": "1g"},
        outlets=[SILVER],
    )

    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command="/opt/dbt-venv/bin/dbt build --select smoke --project-dir $DBT_PROJECT_DIR",
        outlets=[GOLD],
    )

    check_gold = SQLCheckOperator(
        task_id="check_gold",
        conn_id="trino_default",
        sql="SELECT count(*) > 0 FROM iceberg.gold.smoke_summary",
    )

    trino_bronze >> spark_silver >> dbt_gold >> check_gold
