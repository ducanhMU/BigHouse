"""Luồng batch Olist (BR), đủ 9 bảng, theo mô hình chung (data_design/00, 01 §5, 04, 05).

  [NiFi, ngoài DAG]  src-olist-db  ->  bronze.olist__* (9 bảng, mỗi lần nạp FULL là một lô _batch_id)
  silver_step1 : tham chiếu  -> silver.ecom__geolocation, ecom__category_map
  silver_step2 : thực thể    -> silver.ecom__customers, ecom__sellers, ecom__products
  silver_step3 : giao dịch   -> silver.ecom__orders, ecom__order_items, ecom__payments
  silver_step4 : text        -> silver.ecom__reviews
                 (dòng bị chặn -> silver.ecom__rejected; mỗi bước tự đối soát bronze = silver + rejected)
  dbt_gold     : silver -> gold.sales__orders_wide, sales__daily, sales__category_monthly, sales__product_monthly,
                 ops__delivery_sla, ops__seller_scorecard (kèm test dbt)
  check_gold   : gold có dữ liệu, số đơn hợp lệ ở silver = tổng n_orders ở gold.sales__daily

Chạy tay sau khi NiFi nạp xong (data_flow/ingestion/nifi_flows/olist_bronze_demo.py).
Bản đích: lên lịch theo Asset bronze do NiFi phát (data_design/00 §9).
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset


def assets(layer, names):
    return [Asset(f"iceberg://lakehouse/{layer}/{n}") for n in names]


STEPS = {
    "1": (["olist__geolocation", "olist__product_category_name_translation"],
          ["ecom__geolocation", "ecom__category_map"]),
    "2": (["olist__customers", "olist__sellers", "olist__products"],
          ["ecom__customers", "ecom__sellers", "ecom__products"]),
    "3": (["olist__orders", "olist__order_items", "olist__order_payments"],
          ["ecom__orders", "ecom__order_items", "ecom__payments"]),
    "4": (["olist__order_reviews"], ["ecom__reviews"]),
}
GOLD = assets("gold", ["sales__orders_wide", "sales__daily", "sales__category_monthly", "sales__product_monthly",
                       "ops__delivery_sla", "ops__seller_scorecard"])

with DAG(
    dag_id="ecom__p0__olist_batch",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ecom", "olist", "sales", "ops"],
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
) as dag:
    silver = []
    for step, (bronze, silver_tables) in STEPS.items():
        silver.append(SparkSubmitOperator(
            task_id=f"silver_step{step}",
            conn_id="spark_default",
            application="/opt/airflow/spark_jobs/ecom_silver__olist.py",
            application_args=["--step", step, "--target-schema", "silver"],
            name=f"ecom_silver__olist_step{step}",
            pool="spark",
            conf={"spark.cores.max": "2", "spark.executor.memory": "2g", "spark.sql.shuffle.partitions": "8"},
            inlets=assets("bronze", bronze),
            outlets=assets("silver", silver_tables),
        ))

    dbt_gold = BashOperator(
        task_id="dbt_gold",
        # ops__returns, ops__order_lifecycle cần bảng của UCI/shop: DAG ecom__gold__chu_de build
        bash_command="/opt/dbt-venv/bin/dbt build --select sales ops --exclude ops__returns ops__order_lifecycle "
                     "--project-dir $DBT_PROJECT_DIR",
        outlets=GOLD,
        pool="trino",  # 1 slot: không để 2 lượt dbt cùng đè heap Trino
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

    silver[0] >> silver[1] >> silver[2] >> silver[3] >> dbt_gold >> check_gold
