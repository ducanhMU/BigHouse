-- Vận hành: giao hàng theo thị trường × vùng của khách × tháng đặt hàng (data_design/05 §6).
-- Chỉ đơn đã giao có số ngày giao hợp lệ (R-ORD-05 thì delivery_days NULL, không tính).
select
    market,
    coalesce(customer_region, 'unknown')                                    as region,
    purchase_month                                                          as order_month,
    count(*)                                                                as n_delivered,
    avg(delivery_days)                                                      as avg_delivery_days,
    approx_percentile(delivery_days, 0.9)                                   as p90_delivery_days,
    count_if(is_late)                                                       as n_late,
    cast(count_if(is_late) as double) / nullif(count(is_late), 0)           as pct_late,
    avg(case when is_late then delay_days end)                              as avg_delay_days_late,
    current_timestamp                                                       as _gold_ts
from {{ ref('sales__orders_wide') }}
where status = 'delivered' and delivery_days is not null
group by 1, 2, 3
