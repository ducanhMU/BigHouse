-- 1 dòng = 1 đơn hợp lệ có khách: các phiên (không bot) của khách trong 30 ngày trước khi mua (data_design/05 §3).
-- Kênh chạm đầu = phiên sớm nhất trong cửa sổ; kênh chạm cuối = phiên mua (order_key trùng), không có thì phiên muộn nhất.
with o as (
    select order_key, market, customer_key, purchase_ts, order_value_usd
    from {{ ref('sales__orders_wide') }}
    where is_valid_sale and customer_key is not null
),

s as (
    select o.order_key, ss.session_id, ss.session_start_ts, ss.traffic_source, ss.traffic_medium, ss.device_category,
           ss.n_searches, ss.n_items_viewed, (ss.order_key = o.order_key) as is_converting
    from o
    join {{ source('silver', 'ecom__sessions') }} ss
      on ss.customer_key = o.customer_key
     and ss.session_start_ts <= o.purchase_ts + interval '10' minute
     and ss.session_start_ts > o.purchase_ts - interval '30' day
     and not ss.is_bot
)

select
    o.order_key,
    o.market,
    o.customer_key,
    o.purchase_ts,
    o.order_value_usd,
    count(s.session_id)                                                             as n_sessions,
    cast(date_diff('second', min(s.session_start_ts), o.purchase_ts) as double) / 86400 as days_first_session_to_purchase,
    min_by(coalesce(s.traffic_source, '(none)'), s.session_start_ts)                as first_touch_source,
    min_by(coalesce(s.traffic_medium, '(none)'), s.session_start_ts)                as first_touch_medium,
    coalesce(max_by(case when s.is_converting then s.traffic_source end, s.is_converting),
             max_by(s.traffic_source, s.session_start_ts))                          as last_touch_source,
    max_by(s.device_category, s.session_start_ts)                                   as last_touch_device,
    coalesce(sum(s.n_searches), 0)                                                  as n_searches,
    coalesce(sum(s.n_items_viewed), 0)                                              as n_items_viewed,
    coalesce(bool_or(s.is_converting), false)                                       as has_converting_session,
    current_timestamp                                                               as _gold_ts
from o
left join s on s.order_key = o.order_key
group by 1, 2, 3, 4, 5
