-- Bán hàng theo ngày, mỗi thị trường (data_design/05 §2). Chỉ đơn hợp lệ. P0: tiền địa phương; P1 thêm USD.
select
    market,
    purchase_date_local                                              as sale_date,
    currency,
    count(*)                                                         as n_orders,
    sum(n_units)                                                     as n_units,
    sum(items_value_local)                                           as items_value_local,
    sum(freight_value_local)                                         as freight_value_local,
    sum(order_value_local)                                           as order_value_local,
    cast(sum(order_value_local) / nullif(count(*), 0) as decimal(14, 2)) as avg_order_value_local,
    count_if(is_late)                                                as n_late,
    current_timestamp                                                as _gold_ts
from {{ ref('sales__orders_wide') }}
where is_valid_sale
group by 1, 2, 3
