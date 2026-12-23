-- Thị trường × từ khoá chuẩn hoá (search_term_norm: chữ thường, bỏ dấu) × tuần: số lần tìm, % không có kết quả,
-- % phiên tìm rồi mua, danh mục được xem nhiều nhất sau khi tìm (trong cùng phiên). Bỏ phiên bot.
with s as (
    select e.market, e.session_id, e.event_id, e.event_ts, e.search_term_norm, e.search_lang, e.n_results,
           date_trunc('week', e.event_date_local) as search_week, ss.converted
    from {{ source('silver', 'ecom__events') }} e
    join {{ source('silver', 'ecom__sessions') }} ss on ss.session_id = e.session_id
    where e.event_name = 'search' and e.search_term_norm is not null and not ss.is_bot
),

xem_sau as (
    select s.market, s.search_term_norm, s.search_week, coalesce(p.category_l1, i.item_category, 'unknown') as category,
           count(*) as n
    from s
    join {{ source('silver', 'ecom__event_items') }} i
      on i.session_id = s.session_id and i.event_name = 'view_item' and i.event_ts > s.event_ts
    left join {{ source('silver', 'ecom__products') }} p on p.product_key = i.product_key
    group by 1, 2, 3, 4
),

top_cat as (
    select market, search_term_norm, search_week, max_by(category, n) as top_category_viewed
    from xem_sau
    group by 1, 2, 3
)

select
    s.market,
    s.search_term_norm,
    max(s.search_lang)                                                               as search_lang,
    s.search_week,
    count(*)                                                                         as n_searches,
    count(distinct s.session_id)                                                     as n_sessions,
    cast(count_if(s.n_results = 0) as double) / nullif(count(*), 0)                  as pct_zero_results,
    cast(count(distinct case when s.converted then s.session_id end) as double)
        / nullif(count(distinct s.session_id), 0)                                    as pct_sessions_converted,
    max(t.top_category_viewed)                                                       as top_category_viewed,
    current_timestamp                                                                as _gold_ts
from s
left join top_cat t on t.market = s.market and t.search_term_norm = s.search_term_norm and t.search_week = s.search_week
group by 1, 2, 4
