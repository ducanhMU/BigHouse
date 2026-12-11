-- Bảng trung tâm chủ đề Bán hàng: 1 dòng = 1 đơn (data_design/05 §2). Chỉ JOIN, không tính lại chỉ số của silver:
-- đơn + khách (vùng) + giá trị local/USD + hình thức thanh toán chính (PR-10, chọn ở silver) + số tiền khách trả
-- + số món, sản phẩm, người bán + giao hàng, trễ hạn + điểm review (PR-09).
-- Chưa có (luồng khác): phiên mua (kênh, thiết bị), ticket, trả hàng.
with review_ranked as (
    select
        r.*,
        count(*) over (partition by r.order_key) as n_reviews,
        -- PR-09: nhiều review cho một đơn -> answered_ts mới nhất -> created_ts mới nhất -> review_key
        row_number() over (
            partition by r.order_key
            order by r.answered_ts desc nulls last, r.created_ts desc nulls last, r.review_key
        ) as rn
    from {{ source('silver', 'ecom__reviews') }} r
    where r.order_key is not null
),

review as (
    select order_key, rating, title, body, n_reviews
    from review_ranked
    where rn = 1
),

pay as (
    select
        order_key,
        count(*)                                        as n_payments,
        sum(payment_value_local)                        as payment_value_local,
        sum(payment_value_usd)                          as payment_value_usd,
        max(installments)                               as max_installments
    from {{ source('silver', 'ecom__payments') }}
    group by 1
)

select
    o.order_key,
    o.market,
    o.source_system,
    o.source_order_id,
    o.source_customer_id,
    o.customer_key,
    c.region                                            as customer_region,
    c.city                                              as customer_city,
    o.status,
    o.source_status,
    o.is_valid_sale,
    o.purchase_ts,
    o.purchase_date_local,
    date_trunc('month', o.purchase_date_local)          as purchase_month,
    o.paid_ts,
    o.shipped_ts,
    o.delivered_ts,
    o.estimated_delivery_date,
    o.delivery_days,
    o.delay_days,
    o.is_late,
    o.has_timestamp_issue,
    o.currency,
    o.n_lines,
    o.n_units,
    o.n_products,
    o.n_sellers,
    o.items_value_local,
    o.freight_value_local,
    o.discount_local,
    o.order_value_local,
    o.fx_rate_to_usd,
    o.items_value_usd,
    o.freight_value_usd,
    o.discount_usd,
    o.order_value_usd,
    o.payment_method,
    coalesce(p.n_payments, 0)                           as n_payments,
    p.payment_value_local,
    p.payment_value_usd,
    p.max_installments,
    r.rating                                            as review_rating,
    (r.title is not null or r.body is not null)         as has_review_comment,
    coalesce(r.n_reviews, 0)                            as n_reviews,
    cardinality(o.dq_flags) > 0                         as has_dq_flags,
    o.is_synthetic,
    current_timestamp                                   as _gold_ts
from {{ source('silver', 'ecom__orders') }} o
left join {{ source('silver', 'ecom__customers') }} c on c.customer_key = o.customer_key
left join pay p on p.order_key = o.order_key
left join review r on r.order_key = o.order_key
