-- 1 dòng = 1 khách (data_design/05 §3). Chỉ số đơn lấy từ sales__orders_wide (đơn hợp lệ), không tính lại.
-- RFM tính trong từng thị trường, "hôm nay" = ngày đặt hàng mới nhất của thị trường đó (BR 2017, UK 2010 là dữ liệu
-- lịch sử). Điểm 1–5 theo ntile; phân khúc theo cặp R/F.
with o as (
    select * from {{ ref('sales__orders_wide') }} where is_valid_sale and customer_key is not null
),

asof as (
    select market, max(purchase_date_local) as as_of_date from o group by 1
),

ord as (
    select
        customer_key,
        min(purchase_ts)                                   as first_order_ts,
        max(purchase_ts)                                   as last_order_ts,
        max(purchase_date_local)                           as last_order_date,
        count(*)                                           as n_orders,
        sum(order_value_usd)                               as total_spend_usd,
        avg(order_value_usd)                               as aov_usd,
        sum(order_value_local)                             as total_spend_local,
        max(currency)                                      as currency
    from o
    group by 1
),

ses as (
    select s.customer_key,
           count_if(s.session_date_local > date_add('day', -30, a.as_of_date)) as n_sessions_30d,
           count(*)                                                          as n_sessions
    from {{ source('silver', 'ecom__sessions') }} s
    left join asof a on a.market = s.market
    where s.customer_key is not null and not s.is_bot
    group by 1
),

kenh as (
    select customer_key, max_by(traffic_source, n) as main_channel
    from (
        select customer_key, coalesce(traffic_source, '(none)') as traffic_source, count(*) as n
        from {{ source('silver', 'ecom__sessions') }}
        where customer_key is not null and not is_bot
        group by 1, 2
    )
    group by 1
),

tk as (
    select customer_key, count(*) as n_tickets
    from {{ source('silver', 'ecom__support_tickets') }} where customer_key is not null group by 1
),

rv as (
    select customer_key, avg(rating) as avg_review_rating, avg(sentiment_score) as avg_sentiment_score,
           count(*) as n_reviews
    from {{ source('silver', 'ecom__reviews') }} where customer_key is not null and market <> 'EXT' group by 1
),

rt as (
    select customer_key, count(*) as n_returns
    from {{ source('silver', 'ecom__returns') }} where customer_key is not null group by 1
),

base as (
    select
        c.customer_key, c.market, c.source_system, c.country, c.region, c.city, c.first_seen_ts, c.is_guest,
        c.is_synthetic,
        ord.first_order_ts, ord.last_order_ts, coalesce(ord.n_orders, 0) as n_orders, ord.total_spend_usd, ord.aov_usd,
        ord.total_spend_local, ord.currency,
        case when ord.n_orders > 1
             then cast(date_diff('second', ord.first_order_ts, ord.last_order_ts) as double) / 86400 / (ord.n_orders - 1)
        end                                                                     as avg_days_between_orders,
        date_diff('day', ord.last_order_date, a.as_of_date)                     as recency_days,
        coalesce(ses.n_sessions_30d, 0)                                         as n_sessions_30d,
        coalesce(ses.n_sessions, 0)                                             as n_sessions,
        kenh.main_channel,
        coalesce(tk.n_tickets, 0)                                               as n_tickets,
        rv.avg_review_rating, rv.avg_sentiment_score, coalesce(rv.n_reviews, 0) as n_reviews,
        coalesce(rt.n_returns, 0) > 0                                           as has_return
    from {{ source('silver', 'ecom__customers') }} c
    left join ord on ord.customer_key = c.customer_key
    left join asof a on a.market = c.market
    left join ses on ses.customer_key = c.customer_key
    left join kenh on kenh.customer_key = c.customer_key
    left join tk on tk.customer_key = c.customer_key
    left join rv on rv.customer_key = c.customer_key
    left join rt on rt.customer_key = c.customer_key
),

rfm as (
    select
        b.*,
        case when n_orders > 0 then ntile(5) over (partition by market, n_orders > 0 order by recency_days desc) end as r_score,
        case when n_orders > 0 then ntile(5) over (partition by market, n_orders > 0 order by n_orders, total_spend_usd) end as f_score,
        case when n_orders > 0 then ntile(5) over (partition by market, n_orders > 0 order by total_spend_usd) end as m_score
    from base b
)

select
    customer_key, market, source_system, country, region, city, first_seen_ts, is_guest,
    first_order_ts, last_order_ts, n_orders, currency, total_spend_local, total_spend_usd, aov_usd,
    avg_days_between_orders, recency_days, r_score, f_score, m_score,
    case
        when n_orders = 0                    then 'no_purchase'
        when r_score >= 4 and f_score >= 4   then 'champions'
        when r_score >= 3 and f_score >= 3   then 'loyal'
        when r_score >= 4 and f_score <= 2   then 'new_promising'
        when r_score <= 2 and f_score >= 4   then 'at_risk'
        when r_score <= 2 and f_score <= 2   then 'hibernating'
        else 'need_attention'
    end                                                                         as rfm_segment,
    n_sessions, n_sessions_30d, main_channel, n_tickets, n_reviews, avg_review_rating, avg_sentiment_score,
    has_return, is_synthetic,
    current_timestamp                                                           as _gold_ts
from rfm
