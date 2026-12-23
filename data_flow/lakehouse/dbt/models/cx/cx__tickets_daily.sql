-- Thị trường × ngày tạo ticket (giờ địa phương) × intent dự đoán (chưa có mô hình M2 thì 'unclassified').
-- % gắn được đơn, % liên quan đơn trễ, cảm xúc TB, phân bố mức khẩn.
select
    t.market,
    t.created_date_local                                                as ticket_date,
    coalesce(t.intent_pred, 'unclassified')                             as intent,
    count(*)                                                            as n_tickets,
    cast(count(t.order_key) as double) / count(*)                       as pct_linked_order,
    cast(count_if(o.is_late) as double) / nullif(count(t.order_key), 0) as pct_late_order,
    avg(t.sentiment_score)                                              as avg_sentiment_score,
    count_if(t.urgency = 'high')                                        as n_high_urgency,
    count_if(t.urgency = 'medium')                                      as n_medium_urgency,
    count_if(t.urgency = 'low')                                         as n_low_urgency,
    current_timestamp                                                   as _gold_ts
from {{ source('silver', 'ecom__support_tickets') }} t
left join {{ source('silver', 'ecom__orders') }} o on o.order_key = t.order_key
group by 1, 2, 3
