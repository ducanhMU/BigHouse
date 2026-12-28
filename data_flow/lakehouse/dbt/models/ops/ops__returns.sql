-- Thị trường × danh mục chung cấp 1 × tháng trả (giờ địa phương): số dòng trả, số món, giá trị trả, lý do phổ biến (shop).
-- Tỷ lệ trả theo món = món trả / món bán (n_units từ sales__category_monthly cùng tháng, không tính lại doanh thu).
with r as (
    select r.market, coalesce(p.category_l1, 'unknown') as category_l1,
           date_trunc('month', r.return_date_local) as return_month,
           r.quantity, r.return_value_local, r.return_value_usd, r.reason_code, r.order_key, r.currency
    from {{ source('silver', 'ecom__returns') }} r
    left join {{ source('silver', 'ecom__products') }} p on p.product_key = r.product_key
),

ly_do as (
    select market, category_l1, return_month, max_by(reason_code, n) as top_reason
    from (select market, category_l1, return_month, reason_code, count(*) as n from r where reason_code is not null
          group by 1, 2, 3, 4)
    group by 1, 2, 3
),

ban as (
    select market, category_l1, sale_month, sum(n_units) as n_units_sold
    from {{ ref('sales__category_monthly') }}
    group by 1, 2, 3
)

select
    r.market,
    r.category_l1,
    r.return_month,
    max(r.currency)                                                    as currency,
    count(*)                                                           as n_return_lines,
    count(distinct r.order_key)                                        as n_orders_with_return,
    coalesce(sum(r.quantity), 0)                                       as n_units_returned,
    sum(r.return_value_local)                                          as return_value_local,
    sum(r.return_value_usd)                                            as return_value_usd,
    max(b.n_units_sold)                                                as n_units_sold,
    cast(coalesce(sum(r.quantity), 0) as double) / nullif(max(b.n_units_sold), 0) as unit_return_rate,
    max(l.top_reason)                                                  as top_reason,
    current_timestamp                                                  as _gold_ts
from r
left join ly_do l on l.market = r.market and l.category_l1 = r.category_l1 and l.return_month = r.return_month
left join ban b on b.market = r.market and b.category_l1 = r.category_l1 and b.sale_month = r.return_month
group by 1, 2, 3
