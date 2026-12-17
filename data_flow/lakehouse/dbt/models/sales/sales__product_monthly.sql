-- Sản phẩm × tháng đặt hàng (data_design/05 §2): như sales__category_monthly nhưng theo sản phẩm.
-- title, main_image_url: Olist không có (NULL); sản phẩm Amazon/shop sẽ có.
with base as (
    select
        o.market,
        o.purchase_month                                as sale_month,
        o.currency,
        o.order_key,
        o.is_valid_sale,
        o.status,
        i.product_key,
        i.seller_key,
        i.quantity,
        i.line_value_local,
        i.line_value_usd
    from {{ source('silver', 'ecom__order_items') }} i
    join {{ ref('sales__orders_wide') }} o on o.order_key = i.order_key
    where o.is_valid_sale or o.status = 'returned'
)

select
    b.market,
    b.product_key,
    b.sale_month,
    p.title,
    p.main_image_url,
    coalesce(p.category_l1, 'unknown')                                           as category_l1,
    coalesce(p.category_l2, 'unknown')                                           as category_l2,
    b.currency,
    count(distinct case when b.is_valid_sale then b.order_key end)               as n_orders,
    coalesce(sum(case when b.is_valid_sale then b.quantity end), 0)              as n_units,
    coalesce(sum(case when b.is_valid_sale then b.line_value_local end), 0)      as items_value_local,
    sum(case when b.is_valid_sale then b.line_value_usd end)                     as items_value_usd,
    cast(sum(case when b.is_valid_sale then b.line_value_local end)
         / nullif(sum(case when b.is_valid_sale then b.quantity end), 0) as decimal(14, 2)) as avg_unit_price_local,
    count(distinct b.seller_key)                                                 as n_sellers,
    cast(count(distinct case when b.status = 'returned' then b.order_key end) as double)
        / nullif(count(distinct b.order_key), 0)                                 as return_rate,
    current_timestamp                                                            as _gold_ts
from base b
left join {{ source('silver', 'ecom__products') }} p on p.product_key = b.product_key
group by 1, 2, 3, 4, 5, 6, 7, 8
