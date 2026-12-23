-- Thị trường × khoảng trễ (on_time, 1-3, 4-7, >7 ngày) của đơn đã giao: rating TB, % review tiêu cực (rating <= 2),
-- tỷ lệ có ticket, tỷ lệ khách mua lại (có đơn hợp lệ sau đơn này).
with o as (
    select order_key, market, customer_key, purchase_ts, review_rating, delay_days,
           case when delay_days is null then null
                when delay_days <= 0 then 'on_time'
                when delay_days <= 3 then '1-3'
                when delay_days <= 7 then '4-7'
                else '>7' end as delay_bucket
    from {{ ref('sales__orders_wide') }}
    where delivered_ts is not null
),

tk as (select distinct order_key from {{ source('silver', 'ecom__support_tickets') }} where order_key is not null),

lai as (
    select o.order_key, bool_or(n.purchase_ts > o.purchase_ts) as repurchased
    from o
    join {{ ref('sales__orders_wide') }} n on n.customer_key = o.customer_key and n.is_valid_sale
    group by 1
)

select
    o.market,
    o.delay_bucket,
    count(*)                                                                    as n_orders,
    avg(o.review_rating)                                                        as avg_review_rating,
    cast(count_if(o.review_rating <= 2) as double) / nullif(count(o.review_rating), 0) as pct_negative_review,
    cast(count(tk.order_key) as double) / count(*)                              as pct_with_ticket,
    cast(count_if(lai.repurchased) as double) / count(*)                        as repurchase_rate,
    current_timestamp                                                           as _gold_ts
from o
left join tk on tk.order_key = o.order_key
left join lai on lai.order_key = o.order_key
where o.delay_bucket is not null
group by 1, 2
