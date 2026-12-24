"""Gold theo chủ đề (data_design/05): dbt build sales, ops, funnel, journey, cx, search, ml, dq (kèm test).

Chạy khi bất kỳ DAG silver nào ghi xong (Asset silver; Olist có DAG riêng ecom__p0__olist_batch tự chạy dbt sales ops).
max_active_runs = 1: nhiều Asset về cùng lúc thì gộp vào lần chạy kế. Test dbt lỗi thì dừng, không ghi đè bảng
cũ của model lỗi và các model phía sau nó (data_design/04 §7).
check_gold: gold có dữ liệu và số đơn hợp lệ ở silver = tổng n_orders ở gold.sales__daily.
"""
from datetime import datetime, timedelta

from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

TOPICS = ["sales", "ops", "funnel", "journey", "cx", "search", "ml", "dq"]
SILVER = ["ecom__fx_rates", "ecom__orders", "ecom__products", "ecom__reviews", "ecom__events", "ecom__sessions",
          "ecom__support_tickets", "ecom__generator_injected"]
schedule = Asset(f"iceberg://lakehouse/silver/{SILVER[0]}")
for t in SILVER[1:]:
    schedule = schedule | Asset(f"iceberg://lakehouse/silver/{t}")

with DAG(
    dag_id="ecom__gold__chu_de",
    schedule=schedule,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecom", "gold"] + TOPICS,
    doc_md=__doc__,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command=f"/opt/dbt-venv/bin/dbt build --select {' '.join(TOPICS)} --project-dir $DBT_PROJECT_DIR",
        outlets=[Asset(f"iceberg://lakehouse/gold/{t}") for t in TOPICS],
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
    dbt_gold >> check_gold
