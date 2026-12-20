"""Đưa mô tả bảng/cột và lineage của dbt lên kho để OpenMetadata đọc (do infra cung cấp).

docs_generate : dbt docs generate -> manifest.json + catalog.json
day_len_kho   : chép 2 file lên s3://warehouse/dbt-artifacts/
Sau đó pipeline `lakehouse_trino_dbt` của OpenMetadata (03:20 UTC) đọc và cập nhật catalog.

Muốn chatbot/serving hiểu bảng gold: viết `description` cho model và cột trong schema.yml của dbt.
"""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

TARGET = "/tmp/dbt-docs"

with DAG(
    dag_id="infra__dbt__openmetadata",
    schedule="45 2 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["infra", "dbt", "openmetadata"],
    doc_md=__doc__,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
) as dag:
    docs = BashOperator(
        task_id="docs_generate",
        bash_command=f"/opt/dbt-venv/bin/dbt docs generate --project-dir $DBT_PROJECT_DIR --target-path {TARGET}",
    )

    @task
    def day_len_kho():
        import boto3   # khoá S3 của user spark đã có sẵn trong biến môi trường

        s3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://object-storage:9000"))
        for f in ("manifest.json", "catalog.json"):
            s3.upload_file(f"{TARGET}/{f}", "warehouse", f"dbt-artifacts/{f}")
            print(f"s3://warehouse/dbt-artifacts/{f}: {os.path.getsize(f'{TARGET}/{f}')} byte")

    docs >> day_len_kho()
