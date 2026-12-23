-- Sản phẩm × tháng (giờ địa phương): xem, thêm giỏ, mua; xem -> mua; bỏ giỏ; cờ "xem nhiều mua ít"
-- (lượt xem >= p75 và tỷ lệ xem -> mua <= p25 trong cùng thị trường × tháng). Bỏ phiên bot.
with it as (
    select
        i.market, i.product_key, i.session_id, i.event_name, i.quantity, i.price_usd,
        date_trunc('month', i.event_date_local) as event_month
    from {{ source('silver', 'ecom__event_items') }} i
    join {{ source('silver', 'ecom__sessions') }} s on s.session_id = i.session_id
    where not s.is_bot
      and i.event_name in ('view_item', 'add_to_cart', 'remove_from_cart', 'purchase')
),

agg as (
    select
        market, product_key, event_month,
        count_if(event_name = 'view_item')                                         as n_views,
        count(distinct case when event_name = 'view_item' then session_id end)     as n_view_sessions,
        count_if(event_name = 'add_to_cart')                                       as n_add_to_cart,
        count(distinct case when event_name = 'add_to_cart' then session_id end)   as n_cart_sessions,
        count_if(event_name = 'remove_from_cart')                                  as n_remove_from_cart,
        count(distinct case when event_name = 'purchase' then session_id end)      as n_purchase_sessions,
        coalesce(sum(case when event_name = 'purchase' then quantity end), 0)      as n_units_purchased,
        sum(case when event_name = 'purchase' then price_usd * quantity end)       as purchase_value_usd
    from it
    group by 1, 2, 3
),

rate as (
    select
        a.*,
        cast(n_purchase_sessions as double) / nullif(n_view_sessions, 0)        as view_to_purchase_rate,
        1 - cast(n_purchase_sessions as double) / nullif(n_cart_sessions, 0)   as cart_abandon_rate
    from agg a
),

nguong as (
    select market, event_month,
           approx_percentile(n_views, 0.75)              as p75_views,
           approx_percentile(view_to_purchase_rate, 0.25) as p25_rate
    from rate
    group by 1, 2
)

select
    r.market,
    r.product_key,
    p.title,
    p.category_l1,
    p.category_l2,
    r.event_month,
    r.n_views, r.n_view_sessions, r.n_add_to_cart, r.n_cart_sessions, r.n_remove_from_cart,
    r.n_purchase_sessions, r.n_units_purchased, r.purchase_value_usd,
    r.view_to_purchase_rate,
    greatest(r.cart_abandon_rate, 0)                                             as cart_abandon_rate,
    rank() over (partition by r.market, r.event_month order by r.n_views desc)  as view_rank,
    coalesce(r.n_views >= n.p75_views and r.view_to_purchase_rate <= n.p25_rate, false) as is_high_view_low_buy,
    current_timestamp                                                            as _gold_ts
from rate r
join nguong n on n.market = r.market and n.event_month = r.event_month
left join {{ source('silver', 'ecom__products') }} p on p.product_key = r.product_key
