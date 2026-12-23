-- Đặc trưng phiên cho M5 (phiên có mua không), bỏ phiên bot. Giờ, thứ theo giờ địa phương thị trường.
-- is_returning: ga_session_number > 1 ở sự kiện đầu phiên. label = converted.
with ev as (
    select session_id, min_by(ga_session_number, event_ts) as ga_session_number
    from {{ source('silver', 'ecom__events') }}
    group by 1
),

gia as (
    select session_id, avg(price_usd) as avg_viewed_price_usd, count(distinct product_key) as n_distinct_products
    from {{ source('silver', 'ecom__event_items') }}
    where event_name = 'view_item'
    group by 1
),

s as (
    select s.*,
           case s.market when 'BR' then at_timezone(s.session_start_ts, 'America/Sao_Paulo')
                         when 'UK' then at_timezone(s.session_start_ts, 'Europe/London')
                         when 'VN' then at_timezone(s.session_start_ts, 'Asia/Ho_Chi_Minh')
                         else at_timezone(s.session_start_ts, 'America/New_York') end as start_local
    from {{ source('silver', 'ecom__sessions') }} s
    where not s.is_bot
)

select
    s.session_id,
    s.market,
    s.session_date_local,
    hour(s.start_local)                              as start_hour_local,
    day_of_week(s.start_local)                       as start_dow_local,
    coalesce(s.device_category, 'unknown')           as device_category,
    coalesce(s.traffic_source, '(none)')             as traffic_source,
    coalesce(s.traffic_medium, '(none)')             as traffic_medium,
    s.customer_key is not null                       as is_logged_in,
    coalesce(ev.ga_session_number, 1) > 1            as is_returning,
    s.duration_s,
    s.n_events,
    s.n_page_views,
    s.n_searches,
    s.n_zero_result_searches,
    s.n_items_viewed,
    coalesce(g.n_distinct_products, 0)               as n_distinct_products_viewed,
    g.avg_viewed_price_usd,
    s.n_add_to_cart,
    s.converted                                      as label,
    current_timestamp                                as _gold_ts
from s
left join ev on ev.session_id = s.session_id
left join gia g on g.session_id = s.session_id
