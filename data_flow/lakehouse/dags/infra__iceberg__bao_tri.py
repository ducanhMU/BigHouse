"""Bảo trì bảng Iceberg hằng ngày lúc 02:00 UTC (do infra cung cấp).

Gộp file nhỏ (streaming sinh nhiều file nhỏ), xoá snapshot cũ, xoá file mồ côi — cho mọi bảng
trong bronze/silver/gold. Chạy bằng Spark vì bộ procedure bảo trì của Iceberg trên Spark đầy đủ nhất.
"""
from datetime import datetime

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG

with DAG(
    dag_id="infra__iceberg__bao_tri",
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["infra", "iceberg"],
    doc_md=__doc__,
) as dag:
    SparkSubmitOperator(
        task_id="bao_tri",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/iceberg_maintenance.py",
        application_args=["--namespaces", "bronze,silver,gold", "--snapshot-days", "7", "--orphan-days", "3"],
        name="iceberg_maintenance",
        pool="spark",
    )
