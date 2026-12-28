-- M2 trên dữ liệu vận hành: intent dự đoán (silver ticket) ↔ nhãn thật từ manifest generator, theo ngày × thị trường.
-- Chưa chạy mô hình thì n_predicted = 0, accuracy NULL.
select
    t.market,
    t.created_date_local                                                       as ticket_date,
    count(*)                                                                   as n_tickets,
    count(t.intent_pred)                                                       as n_predicted,
    count_if(t.intent_pred = l.intent_true)                                    as n_correct,
    cast(count_if(t.intent_pred = l.intent_true) as double) / nullif(count(t.intent_pred), 0) as accuracy,
    max(t.intent_model)                                                        as intent_model,
    current_timestamp                                                          as _gold_ts
from {{ source('silver', 'ecom__support_tickets') }} t
join {{ source('silver', 'ecom__generator_ticket_labels') }} l on l.ticket_key = t.ticket_key
group by 1, 2
