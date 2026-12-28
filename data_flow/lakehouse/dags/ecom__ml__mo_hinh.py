"""Spark ML (data_design/03 §6), job spark_jobs/ecom_ml.py.

Huấn luyện: M1–M4 (dữ liệu tĩnh) chỉ khi chưa có bản active; M5 phiên có mua (GBT) 7 ngày/lần; M6 gợi ý (ALS) mỗi lượt.
Chấm: cảm xúc review chưa chấm (M1 en, lexicon-pt cho Olist), intent + cảm xúc ticket (M2, M1), phiên 3 ngày gần nhất (M5).
Ghi gold.ml__model_runs, cx__complaint_topics (M4), ml__session_purchase_scores + ml__m5_feature_importance (M5),
reco__user_top_n + reco__item_similar (M6).

Hằng ngày 04:50 UTC (11:50 giờ VN, sau lượt nạp Daily 10:30). Trigger tay với conf:
  {"huan_luyen": true}  học lại mọi mô hình;  {"cham_lai": true}  chấm lại cả review đã chấm bằng bản M1 cũ (nặng,
  > 1 giờ, gold dbt_nang sẽ tự full-refresh).
Silver đổi ⇒ ecom__gold__chu_de tự chạy (Asset).
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset

SILVER = ["ecom__reviews", "ecom__support_tickets", "ecom__products", "ecom__category_map"]
GOLD_OUT = ["ml__model_runs", "cx__complaint_topics", "ml__session_purchase_scores", "ml__m5_feature_importance",
            "reco__user_top_n", "reco__item_similar"]

with DAG(
    dag_id="ecom__ml__mo_hinh",
    schedule="50 4 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "ml", "cx"],
    doc_md=__doc__,
    params={"huan_luyen": False, "cham_lai": False},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
) as dag:
    SparkSubmitOperator(
        task_id="ml_huan_luyen_cham",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_ml.py",
        application_args=["--target-schema", "silver",
                          "{{ '--huan-luyen' if params.huan_luyen else '--phan=all' }}",
                          "{{ '--cham-lai' if params.cham_lai else '--phan=all' }}"],
        name="ecom_ml",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.cores": "2",
              "spark.executor.memory": "3g", "spark.driver.memory": "2g",
              "spark.sql.shuffle.partitions": "32"},
        inlets=[Asset("iceberg://lakehouse/gold/ml"), Asset("iceberg://lakehouse/gold/reco"),
                Asset("iceberg://lakehouse/silver/ecom__reviews")],
        outlets=[Asset(f"iceberg://lakehouse/silver/{t}") for t in SILVER]
        + [Asset(f"iceberg://lakehouse/gold/{t}") for t in GOLD_OUT],
    )
