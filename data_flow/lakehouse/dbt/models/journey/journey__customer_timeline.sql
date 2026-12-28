-- Dòng thời gian hợp nhất của khách: 1 dòng = 1 điểm chạm (data_design/05 §3). touch_ts UTC.
-- touch_type: session, search, purchase, delivered, review, ticket, return. attributes: map chuỗi -> chuỗi.
with t as (
    select customer_key, market, session_start_ts as touch_ts, 'session' as touch_type, session_id as ref_key,
           concat(coalesce(traffic_source, '(none)'), '/', coalesce(traffic_medium, '(none)'), ' · ',
                  coalesce(device_category, 'unknown'), ' · ', cast(n_events as varchar), ' sự kiện',
                  case when converted then ' · có mua' else '' end) as summary,
           map(array['traffic_source', 'device', 'landing_page', 'converted'],
               array[traffic_source, device_category, landing_page, cast(converted as varchar)]) as attributes
    from {{ source('silver', 'ecom__sessions') }}
    where customer_key is not null and not is_bot

    union all
    select customer_key, market, event_ts, 'search', event_id,
           concat('tìm "', search_term, '"', case when n_results = 0 then ' (không có kết quả)' else '' end),
           map(array['search_term', 'n_results', 'session_id'], array[search_term, cast(n_results as varchar), session_id])
    from {{ source('silver', 'ecom__events') }}
    where event_name = 'search' and customer_key is not null

    union all
    select customer_key, market, purchase_ts, 'purchase', order_key,
           concat('đặt đơn ', source_order_id, ' · ', cast(n_units as varchar), ' món · ',
                  coalesce(format('%.2f USD', order_value_usd), 'chưa có tỷ giá'), ' · ', coalesce(status, '?')),
           map(array['status', 'order_value_usd', 'payment_method'],
               array[status, cast(order_value_usd as varchar), payment_method])
    from {{ ref('sales__orders_wide') }}
    where customer_key is not null

    union all
    select customer_key, market, delivered_ts, 'delivered', order_key,
           concat('nhận đơn ', source_order_id, case when is_late then concat(' · trễ ', cast(delay_days as varchar), ' ngày')
                                                    else ' · đúng hạn' end),
           map(array['is_late', 'delay_days'], array[cast(is_late as varchar), cast(delay_days as varchar)])
    from {{ ref('sales__orders_wide') }}
    where customer_key is not null and delivered_ts is not null

    union all
    select customer_key, market, created_ts, 'review', review_key,
           concat(cast(rating as varchar), '★ ', coalesce(substr(coalesce(title, body), 1, 120), '')),
           map(array['rating', 'order_key', 'product_key', 'sentiment_label'],
               array[cast(rating as varchar), order_key, product_key, sentiment_label])
    from {{ source('silver', 'ecom__reviews') }}
    where customer_key is not null and market <> 'EXT'

    union all
    select customer_key, market, created_ts, 'ticket', ticket_key,
           concat(coalesce(intent_pred, 'ticket'), ' · ', urgency, ' · ', substr(text, 1, 120)),
           map(array['channel', 'order_key', 'urgency', 'intent_pred'], array[channel, order_key, urgency, intent_pred])
    from {{ source('silver', 'ecom__support_tickets') }}
    where customer_key is not null

    union all
    select customer_key, market, returned_ts, 'return', return_key,
           concat('trả ', cast(quantity as varchar), ' món', coalesce(concat(' · ', reason_code), '')),
           map(array['order_key', 'product_key', 'reason_code', 'status'], array[order_key, product_key, reason_code, status])
    from {{ source('silver', 'ecom__returns') }}
    where customer_key is not null
)

select
    customer_key, market, touch_ts, touch_type, ref_key, summary, attributes,
    row_number() over (partition by customer_key order by touch_ts, touch_type, ref_key) as touch_seq,
    current_timestamp as _gold_ts
from t
where touch_ts is not null
