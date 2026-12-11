-- Thị trường × danh mục chung (cấp 1, cấp 2) × tháng đặt hàng (data_design/05 §2).
-- Doanh thu, số món chỉ tính đơn hợp lệ; tỷ lệ trả = đơn returned / (đơn hợp lệ + đơn returned) có danh mục đó.
with base as (
    select
        o.market,
        o.purchase_month                                as sale_month,
        o.currency,
        o.order_key,
        o.is_valid_sale,
        o.status,
        coalesce(p.category_l1, 'unknown')              as category_l1,
        coalesce(p.category_l2, 'unknown')              as category_l2,
        i.quantity,
        i.line_value_local,
        i.line_value_usd
    from {{ source('silver', 'ecom__order_items') }} i
    join {{ ref('sales__orders_wide') }} o on o.order_key = i.order_key
    left join {{ source('silver', 'ecom__products') }} p on p.product_key = i.product_key
    where o.is_valid_sale or o.status = 'returned'
)

select
    market,
    category_l1,
    category_l2,
    sale_month,
    currency,
    count(distinct case when is_valid_sale then order_key end)                   as n_orders,
    coalesce(sum(case when is_valid_sale then quantity end), 0)                  as n_units,
    coalesce(sum(case when is_valid_sale then line_value_local end), 0)          as items_value_local,
    sum(case when is_valid_sale then line_value_usd end)                         as items_value_usd,
    cast(sum(case when is_valid_sale then line_value_local end)
         / nullif(sum(case when is_valid_sale then quantity end), 0) as decimal(14, 2)) as avg_unit_price_local,
    cast(count(distinct case when status = 'returned' then order_key end) as double)
        / nullif(count(distinct order_key), 0)                                   as return_rate,
    current_timestamp                                                            as _gold_ts
from base
group by 1, 2, 3, 4, 5
