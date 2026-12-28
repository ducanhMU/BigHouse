{{ config(tags=['nang']) }}
-- Sản phẩm × tháng review: số review, rating TB, % tiêu cực (theo nhãn mô hình, chưa có thì theo rating <= 2),
-- khía cạnh nhắc nhiều nhất, chênh rating TB so với tháng trước.
with b as (
    select *, coalesce(sentiment_label, rating_label) as label from {{ ref('cx__review_sentiment') }}
    where product_key is not null
),

asp as (
    select product_key, review_month, max_by(aspect, n) as top_aspect
    from (select product_key, review_month, aspect, count(*) as n
          from b cross join unnest(coalesce(aspects, array[])) as u(aspect) group by 1, 2, 3)
    group by 1, 2
),

m as (
    select product_key, review_month,
           max(product_title) as product_title, max(category_l1) as category_l1,
           array_join(array_sort(array_distinct(array_agg(market))), ',') as markets,
           count(*) as n_reviews, avg(rating) as avg_rating,
           cast(count_if(label = 'negative') as double) / count(*) as pct_negative,
           avg(sentiment_score) as avg_sentiment_score
    from b
    group by 1, 2
)

select
    m.*,
    a.top_aspect,
    m.avg_rating - lag(m.avg_rating) over (partition by m.product_key order by m.review_month) as avg_rating_change,
    current_timestamp as _gold_ts
from m
left join asp a on a.product_key = m.product_key and a.review_month = m.review_month
