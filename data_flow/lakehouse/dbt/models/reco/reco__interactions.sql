-- Tương tác khách × sản phẩm cho M6 (ALS implicit), data_design/05 §9.
-- Trọng số ngầm: xem 1, thêm giỏ 3, mua 5 (mỗi dòng đơn hợp lệ), review >= 4 sao +2.
-- Xem/giỏ lấy từ sự kiện của phiên đã đăng nhập; tên sự kiện chuẩn hoá (generator cố ý tiêm viewItem, add-to-cart…).
-- Mua lấy từ đơn (không từ sự kiện purchase) để phủ cả UCI/Olist và không đếm trùng đơn shop.
with ev as (
    select s.customer_key, e.product_key, e.event_ts,
           lower(regexp_replace(e.event_name, '[^A-Za-z]', '')) as ten
    from {{ source('silver', 'ecom__event_items') }} e
    join {{ source('silver', 'ecom__sessions') }} s on s.session_id = e.session_id
    where s.customer_key is not null and e.product_key is not null and not s.is_bot
),

xem_gio as (
    select customer_key, product_key,
           count_if(ten = 'viewitem')  as n_views,
           count_if(ten = 'addtocart') as n_add_to_cart,
           max(event_ts)               as last_ts
    from ev
    where ten in ('viewitem', 'addtocart')
    group by 1, 2
),

mua as (
    select o.customer_key, i.product_key, count(*) as n_purchases, sum(i.quantity) as n_units,
           max(o.purchase_ts) as last_ts
    from {{ source('silver', 'ecom__order_items') }} i
    join {{ source('silver', 'ecom__orders') }} o on o.order_key = i.order_key
    where o.is_valid_sale and o.customer_key is not null and i.product_key is not null
    group by 1, 2
),

review as (
    select customer_key, product_key, count_if(rating >= 4) as n_good_reviews
    from {{ source('silver', 'ecom__reviews') }}
    where customer_key is not null and product_key is not null
    group by 1, 2
),

kh as (
    select customer_key, max(market) as market
    from (select customer_key, market from {{ source('silver', 'ecom__orders') }} where customer_key is not null
          union all
          select customer_key, market from {{ source('silver', 'ecom__sessions') }} where customer_key is not null)
    group by 1
),

gop as (
    select coalesce(x.customer_key, m.customer_key) as customer_key,
           coalesce(x.product_key, m.product_key)   as product_key,
           coalesce(x.n_views, 0)                   as n_views,
           coalesce(x.n_add_to_cart, 0)             as n_add_to_cart,
           coalesce(m.n_purchases, 0)               as n_purchases,
           coalesce(m.n_units, 0)                   as n_units,
           greatest(coalesce(x.last_ts, m.last_ts), coalesce(m.last_ts, x.last_ts)) as last_ts
    from xem_gio x
    full join mua m on m.customer_key = x.customer_key and m.product_key = x.product_key
)

select g.customer_key,
       k.market,
       g.product_key,
       g.n_views, g.n_add_to_cart, g.n_purchases, g.n_units,
       coalesce(r.n_good_reviews, 0)               as n_good_reviews,
       cast(g.n_views + 3 * g.n_add_to_cart + 5 * g.n_purchases
            + 2 * least(coalesce(r.n_good_reviews, 0), 1) as double) as weight,
       g.last_ts,
       current_timestamp(6)                        as _gold_ts
from gop g
left join review r on r.customer_key = g.customer_key and r.product_key = g.product_key
left join kh k on k.customer_key = g.customer_key
