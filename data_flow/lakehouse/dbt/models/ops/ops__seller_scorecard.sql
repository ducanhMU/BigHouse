-- Vận hành: người bán × tháng đặt hàng (data_design/05 §6). Chỉ đơn hợp lệ.
-- Trễ hạn và điểm review là của cả đơn (đơn nhiều người bán thì tính cho từng người bán trong đơn).
-- Chưa có số ticket (luồng text/ticket chưa chạy).
with seller_orders as (
    select
        i.seller_key,
        o.order_key,
        o.market,
        o.purchase_month,
        o.currency,
        o.status,
        o.is_late,
        o.review_rating,
        sum(i.quantity)                 as n_units,
        sum(i.line_value_local)         as items_value_local,
        sum(i.line_value_usd)           as items_value_usd
    from {{ source('silver', 'ecom__order_items') }} i
    join {{ ref('sales__orders_wide') }} o on o.order_key = i.order_key
    where o.is_valid_sale
      and i.seller_key is not null      -- UK (UCI) không có người bán; shop thiếu store
    group by 1, 2, 3, 4, 5, 6, 7, 8
)

select
    so.market,
    so.seller_key,
    so.purchase_month                                                       as order_month,
    s.region                                                                as seller_region,
    s.city                                                                  as seller_city,
    so.currency,
    count(*)                                                                as n_orders,
    sum(so.n_units)                                                         as n_units,
    sum(so.items_value_local)                                               as items_value_local,
    sum(so.items_value_usd)                                                 as items_value_usd,
    count_if(so.status = 'delivered')                                       as n_delivered,
    count_if(so.is_late)                                                    as n_late,
    cast(count_if(so.is_late) as double) / nullif(count(so.is_late), 0)     as pct_late,
    avg(so.review_rating)                                                   as avg_review_rating,
    count(so.review_rating)                                                 as n_reviewed_orders,
    current_timestamp                                                       as _gold_ts
from seller_orders so
left join {{ source('silver', 'ecom__sellers') }} s on s.seller_key = so.seller_key
group by 1, 2, 3, 4, 5, 6
