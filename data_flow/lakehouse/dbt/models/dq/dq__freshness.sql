-- 1 dòng = 1 bảng silver: lần nạp cuối (_ingest_ts lớn nhất), lần job silver ghi cuối, độ trễ so với mục tiêu.
-- Mục tiêu (phút): sự kiện 30, shop 120, file/tham chiếu 1 ngày; nguồn lịch sử (Olist, UCI) không xét độ tươi.
{% set bang = [('ecom__events', 30), ('ecom__sessions', 60), ('ecom__orders', 120), ('ecom__order_items', 120),
               ('ecom__order_status_history', 120), ('ecom__support_tickets', 1440), ('ecom__reviews', 1440),
               ('ecom__products', 1440), ('ecom__fx_rates', 1440)] %}
with t as (
    {% for b, phut in bang %}
    select '{{ b }}' as table_name, {{ phut }} as target_minutes,
           max(_ingest_ts) as last_ingest_ts, max(_silver_ts) as last_silver_ts, count(*) as n_rows
    from {{ source('silver', b) }}
    {% if b in ['ecom__orders', 'ecom__order_items', 'ecom__reviews', 'ecom__order_status_history'] %}
    where source_system in ('shop', 'amazon')
    {% endif %}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select
    table_name, target_minutes, last_ingest_ts, last_silver_ts, n_rows,
    date_diff('minute', last_silver_ts, current_timestamp)                    as minutes_since_silver,
    date_diff('minute', last_silver_ts, current_timestamp) <= target_minutes  as is_fresh,
    current_timestamp                                                         as _gold_ts
from t
