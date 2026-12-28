"""Gold theo chủ đề (data_design/05): dbt build sales, ops, funnel, journey, cx, search, ml, reco, dq (kèm test).

Chạy khi bất kỳ DAG silver nào ghi xong (Asset silver; Olist có DAG riêng ecom__p0__olist_batch tự chạy dbt sales ops).
max_active_runs = 1: nhiều Asset về cùng lúc thì gộp vào lần chạy kế. Test dbt lỗi thì dừng, không ghi đè bảng
cũ của model lỗi và các model phía sau nó (data_design/04 §7).
check_gold: gold có dữ liệu và số đơn hợp lệ ở silver = tổng n_orders ở gold.sales__daily.
"""
from datetime import datetime, timedelta

from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset

TOPICS = ["sales", "ops", "funnel", "journey", "cx", "search", "ml", "reco", "dq"]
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
    # Model tag "nang" (review 4–5 triệu dòng có text) chạy 1 luồng trước: 2 model này song song từng đẩy heap Trino
    # lên ~4,9 GB (docs/huong-dan/thong-luong-silver-gold.md §5). Pool trino 1 slot: không để 2 lượt dbt cùng lúc.
    dbt_nang = BashOperator(
        task_id="dbt_nang",
        # MERGE incremental vượt giới hạn 2 GB/query khi silver đổi hàng loạt (vd. ML chấm lại sau khi
        # huấn luyện mô hình mới) ⇒ dựng lại bằng full-refresh (CTAS, nhẹ hơn MERGE) rồi build tiếp.
        bash_command=(
            "D='/opt/dbt-venv/bin/dbt'; P='--threads 1 --project-dir '$DBT_PROJECT_DIR; "
            "$D build --select tag:nang $P 2>&1 | tee /tmp/dbt_nang.log; s=${PIPESTATUS[0]}; "
            "[ $s -eq 0 ] && exit 0; grep -q EXCEEDED_LOCAL_MEMORY_LIMIT /tmp/dbt_nang.log || exit $s; "
            "echo '== vượt giới hạn bộ nhớ ⇒ full-refresh'; "
            "$D run --select 'tag:nang,config.materialized:incremental' --full-refresh $P && "
            "$D build --select tag:nang $P"
        ),
        pool="trino",
    )
    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command=f"/opt/dbt-venv/bin/dbt build --select {' '.join(TOPICS)} --exclude tag:nang "
                     "--project-dir $DBT_PROJECT_DIR",
        outlets=[Asset(f"iceberg://lakehouse/gold/{t}") for t in TOPICS],
        pool="trino",
    )
    check_gold = SQLCheckOperator(
        task_id="check_gold",
        conn_id="trino_default",
        sql="""
            -- silver vẫn đổi trong lúc/sau khi build (DAG shop phút 10, race 24/12): số đơn ở gold phải nằm giữa
            -- đơn hợp lệ không đổi sau lúc build và đơn hợp lệ hoặc vừa đổi sau lúc build.
            WITH t0 AS (SELECT min(_gold_ts) AS t FROM iceberg.gold.sales__daily),
                 s AS (SELECT count_if(is_valid_sale AND _silver_ts <= t.t) AS lo,
                              count_if(is_valid_sale OR _silver_ts > t.t) AS hi
                       FROM iceberg.silver.ecom__orders CROSS JOIN t0 t),
                 g AS (SELECT count(*) AS n_rows, sum(n_orders) AS n FROM iceberg.gold.sales__daily)
            SELECT g.n_rows > 0 AND g.n BETWEEN s.lo AND s.hi FROM s CROSS JOIN g
        """,
    )
    dbt_nang >> dbt_gold >> check_gold
