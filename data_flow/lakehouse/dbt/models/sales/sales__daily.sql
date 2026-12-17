-- Bán hàng theo ngày, mỗi thị trường (data_design/05 §2). Chỉ đơn hợp lệ (is_valid_sale).
-- Khách mới trong ngày = khách có đơn hợp lệ đầu tiên (trong thị trường đó) rơi vào ngày này.
with o as (
    select * from {{ ref('sales__orders_wide') }}
    where is_valid_sale
),

first_order as (
    select market, customer_key, min(purchase_date_local) as first_date
    from o
    where customer_key is not null
    group by 1, 2
)

select
    o.market,
    o.purchase_date_local                                                as sale_date,
    o.currency,
    count(*)                                                             as n_orders,
    sum(o.n_units)                                                       as n_units,
    sum(o.items_value_local)                                             as items_value_local,
    sum(o.freight_value_local)                                           as freight_value_local,
    sum(o.order_value_local)                                             as order_value_local,
    cast(sum(o.order_value_local) / nullif(count(*), 0) as decimal(14, 2)) as avg_order_value_local,
    count_if(o.is_late)                                                  as n_late,
    sum(o.items_value_usd)                                               as items_value_usd,
    sum(o.order_value_usd)                                               as order_value_usd,
    cast(sum(o.order_value_usd) / nullif(count(*), 0) as decimal(14, 2)) as avg_order_value_usd,
    count(distinct o.customer_key)                                       as n_customers,
    count(distinct case when o.purchase_date_local = f.first_date then o.customer_key end) as n_new_customers,
    cast(count(distinct case when o.purchase_date_local = f.first_date then o.customer_key end) as double)
        / nullif(count(distinct o.customer_key), 0)                      as pct_new_customers,
    current_timestamp                                                    as _gold_ts
from o
left join first_order f on f.market = o.market and f.customer_key = o.customer_key
group by 1, 2, 3
