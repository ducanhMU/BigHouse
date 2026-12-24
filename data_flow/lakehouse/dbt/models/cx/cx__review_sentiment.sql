{{ config(materialized='incremental', incremental_strategy='merge', unique_key='review_key',
          on_schema_change='append_new_columns', tags=['nang']) }}
-- Incremental (24/12/2026): bản full 4,6 triệu dòng có text làm heap Trino đỉnh ~3,1 GB, chạy hằng giờ là phí.
-- Lần sau chỉ MERGE review/đơn/sản phẩm có _silver_ts mới (job ML điền sentiment phải ghi lại _silver_ts).
-- Dựng lại toàn bộ: dbt run -s cx__review_sentiment --full-refresh
-- 1 dòng = 1 review, mọi nguồn (Olist, shop, Amazon EXT) + sản phẩm, danh mục + đơn (nếu có): trễ hạn của đơn.
-- sentiment_* do job ML (M1, lexicon-pt) điền ở silver; chưa chạy ML thì NULL.
select
    r.review_key, r.source_system, r.market, r.order_key, r.product_key, r.customer_key,
    p.title                                            as product_title,
    coalesce(p.category_l1, 'unknown')                 as category_l1,
    p.category_l2,
    r.rating, r.title, r.body, r.language,
    r.created_ts, r.created_date_local, date_trunc('month', r.created_date_local) as review_month,
    r.helpful_votes, r.is_verified_purchase,
    r.sentiment_label, r.sentiment_score, r.sentiment_model, r.aspects, r.is_rating_text_mismatch,
    o.is_late, o.delay_days,
    case when r.rating <= 2 then 'negative' when r.rating = 3 then 'neutral' else 'positive' end as rating_label,
    r.is_synthetic,
    cardinality(r.dq_flags) > 0                        as has_dq_flags,
    greatest(r._silver_ts, coalesce(o._silver_ts, r._silver_ts), coalesce(p._silver_ts, r._silver_ts)) as _src_ts,
    current_timestamp(6)                                  as _gold_ts
from {{ source('silver', 'ecom__reviews') }} r
left join {{ source('silver', 'ecom__products') }} p on p.product_key = r.product_key
left join {{ source('silver', 'ecom__orders') }} o on o.order_key = r.order_key
{% if is_incremental() %}
where r._silver_ts > (select max(_src_ts) from {{ this }})
   or o._silver_ts > (select max(_src_ts) from {{ this }})
   or p._silver_ts > (select max(_src_ts) from {{ this }})
{% endif %}
