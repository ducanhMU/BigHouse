"""P0 — luồng batch Olist (BR), 2 bảng orders + order_items.

  [NiFi, ngoài DAG]  src-olist-db  ->  bronze.olist__orders, bronze.olist__order_items
  spark_silver   : bronze -> silver.ecom__orders, silver.ecom__order_items (+ ecom__rejected)
  dbt_gold       : silver -> gold.sales__orders_wide, gold.sales__daily (kèm test dbt)
  check_gold     : gold có dữ liệu, số đơn silver hợp lệ = tổng n_orders gold

Chạy tay sau khi NiFi nạp xong (data_flow/ingestion/nifi_flows/olist_bronze_demo.py).
Bản đích: lên lịch theo Asset bronze do NiFi phát (data_design/00 §9).
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

BRONZE = [Asset("iceberg://lakehouse/bronze/olist__orders"), Asset("iceberg://lakehouse/bronze/olist__order_items")]
SILVER = [Asset("iceberg://lakehouse/silver/ecom__orders"), Asset("iceberg://lakehouse/silver/ecom__order_items")]
GOLD = [Asset("iceberg://lakehouse/gold/sales__orders_wide"), Asset("iceberg://lakehouse/gold/sales__daily")]

with DAG(
    dag_id="ecom__p0__olist_batch",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ecom", "p0", "olist", "sales"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
) as dag:
    spark_silver = SparkSubmitOperator(
        task_id="spark_silver",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ecom_silver__olist_orders.py",
        name="ecom_silver__olist_orders",
        pool="spark",
        conf={"spark.cores.max": "2", "spark.executor.memory": "2g", "spark.sql.shuffle.partitions": "8"},
        inlets=BRONZE,
        outlets=SILVER,
    )

    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command="/opt/dbt-venv/bin/dbt build --select sales --project-dir $DBT_PROJECT_DIR",
        outlets=GOLD,
    )

    check_gold = SQLCheckOperator(
        task_id="check_gold",
        conn_id="trino_default",
        sql="""
            SELECT (SELECT count(*) FROM iceberg.gold.sales__daily) > 0
               AND (SELECT count(*) FROM iceberg.silver.ecom__orders WHERE is_valid_sale)
                 = (SELECT sum(n_orders) FROM iceberg.gold.sales__daily)
        """,
    )

    spark_silver >> dbt_gold >> check_gold
