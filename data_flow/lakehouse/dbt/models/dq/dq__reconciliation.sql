-- Ngày × kiểm tra đối soát (data_design/02 §8, 01 §6). expected/actual/diff; passed = diff trong ngưỡng.
-- Đối soát bronze = silver + rejected nằm ở log job Spark (gold không đọc bronze).
with purchase as (
    select e.market, e.event_date_local as check_date,
           count(*) as n_purchase, count(o.order_key) as n_with_order
    from {{ source('silver', 'ecom__events') }} e
    left join {{ source('silver', 'ecom__orders') }} o on o.order_key = e.transaction_order_key
    where e.event_name = 'purchase'
    group by 1, 2
),

usd as (
    select market, purchase_date_local as check_date, count(*) as n_orders,
           count_if(abs(order_value_usd - order_value_local * fx_rate_to_usd) > 0.01) as n_bad
    from {{ source('silver', 'ecom__orders') }}
    where fx_rate_to_usd is not null
    group by 1, 2
),

lifecycle as (
    select market, purchase_date_local as check_date, count(*) as n_orders, count_if(not status_matches_order) as n_bad
    from {{ ref('ops__order_lifecycle') }}
    where source_system = 'shop' and status_matches_order is not null
    group by 1, 2
)

select check_date, market, 'purchase_has_order' as check_name,
       n_purchase as expected, n_with_order as actual, n_purchase - n_with_order as diff,
       n_with_order = n_purchase as passed,
       'purchase có đơn trong ecom__orders (lệch gồm cả S-ORPHAN cố ý và đơn chưa về)' as note
from purchase
union all
select check_date, market, 'order_value_usd_consistent', n_orders, n_orders - n_bad, n_bad, n_bad = 0,
       'order_value_usd = order_value_local × fx_rate_to_usd (±0,01)'
from usd
union all
select check_date, market, 'shop_status_history_matches_order', n_orders, n_orders - n_bad, n_bad, n_bad = 0,
       'trạng thái cuối trong order_status_history = ecom__orders.status (R-OSE-02)'
from lifecycle
