"""Spark ML (data_design/03 §6): huấn luyện M1–M4 khi cần (chưa có bản active hoặc bản active ≥ 7 ngày), rồi chấm
dữ liệu silver còn thiếu: cảm xúc review (M1 en, lexicon-pt cho Olist), intent + cảm xúc ticket (M2, M1),
danh mục sản phẩm UCI 'unknown' (M3). Ghi gold.ml__model_runs, gold.cx__complaint_topics (M4).

Hằng ngày 04:50 UTC (11:50 giờ VN, sau lượt nạp Daily 10:30). Huấn luyện lại tay: trigger với conf {"huan_luyen": true}.
Silver đổi ⇒ ecom__gold__chu_de tự chạy (Asset).
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset

SILVER = ["ecom__reviews", "ecom__support_tickets", "ecom__products", "ecom__category_map"]

with DAG(
    dag_id="ecom__ml__mo_hinh",
    schedule="50 4 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "ml", "cx"],
    doc_md=__doc__,
    params={"huan_luyen": False},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
) as dag:
    SparkSubmitOperator(
        task_id="ml_huan_luyen_cham",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_ml.py",
        application_args=["--target-schema", "silver",
                          "{{ '--huan-luyen' if params.huan_luyen else '--phan=all' }}"],
        name="ecom_ml",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.cores": "2",
              "spark.executor.memory": "3g", "spark.driver.memory": "2g",
              "spark.sql.shuffle.partitions": "32"},
        inlets=[Asset("iceberg://lakehouse/gold/ml"), Asset("iceberg://lakehouse/silver/ecom__reviews")],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER]
        + [Asset("iceberg://lakehouse/gold/ml__model_runs"), Asset("iceberg://lakehouse/gold/cx__complaint_topics")],
    )
