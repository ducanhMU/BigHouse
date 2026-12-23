-- Phễu theo thị trường × ngày phiên (giờ địa phương) × kênh × thiết bị (data_design/05 §4). Bỏ phiên bot (R-SES-01).
-- Các bước dùng cờ reached_* của silver ecom__sessions; doanh thu từ phiên = giá trị purchase trong phiên (USD).
select
    market,
    session_date_local                                                     as session_date,
    coalesce(traffic_source, '(none)')                                     as traffic_source,
    coalesce(traffic_medium, '(none)')                                     as traffic_medium,
    coalesce(device_category, 'unknown')                                   as device_category,
    count(*)                                                               as n_sessions,
    count_if(reached_view_item)                                            as n_view_item,
    count_if(reached_add_to_cart)                                          as n_add_to_cart,
    count_if(reached_checkout)                                             as n_checkout,
    count_if(reached_payment)                                              as n_payment,
    count_if(converted)                                                    as n_purchase,
    cast(count_if(reached_view_item) as double) / nullif(count(*), 0)      as pct_view_item,
    cast(count_if(reached_add_to_cart) as double) / nullif(count_if(reached_view_item), 0) as pct_view_to_cart,
    cast(count_if(reached_checkout) as double) / nullif(count_if(reached_add_to_cart), 0)  as pct_cart_to_checkout,
    cast(count_if(converted) as double) / nullif(count_if(reached_checkout), 0)            as pct_checkout_to_purchase,
    cast(count_if(converted) as double) / nullif(count(*), 0)              as conversion_rate,
    sum(purchase_value_usd)                                                as purchase_value_usd,
    avg(duration_s)                                                        as avg_duration_s,
    bool_and(is_synthetic)                                                 as is_synthetic,
    current_timestamp                                                      as _gold_ts
from {{ source('silver', 'ecom__sessions') }}
where not is_bot
group by 1, 2, 3, 4, 5
