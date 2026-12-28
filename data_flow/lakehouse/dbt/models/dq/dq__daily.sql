-- Ngày nạp (theo _ingest_ts, UTC) × nguồn × bảng silver × rule: số dòng bị chặn (P1, ecom__rejected) hoặc bị gắn cờ
-- (P2/P3, dq_flags), tỷ lệ trên tổng số dòng của bảng trong ngày đó (data_design/05 §10).
{% set bang = ['ecom__orders', 'ecom__order_items', 'ecom__payments', 'ecom__customers', 'ecom__products',
               'ecom__reviews', 'ecom__returns', 'ecom__events', 'ecom__event_items', 'ecom__sessions',
               'ecom__support_tickets', 'ecom__order_status_history'] %}
with flagged as (
    {% for b in bang %}
    select cast(_ingest_ts as date) as load_date,
           {{ "'ga4_sim'" if b in ['ecom__events', 'ecom__event_items'] else 'source_system' }} as source_system,
           '{{ b }}' as table_name, rule, 'flagged' as action
    from {{ source('silver', b) }} cross join unnest(dq_flags) as u(rule)
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

tong as (
    {% for b in bang %}
    select cast(_ingest_ts as date) as load_date,
           {{ "'ga4_sim'" if b in ['ecom__events', 'ecom__event_items'] else 'source_system' }} as source_system,
           '{{ b }}' as table_name, count(*) as n_rows
    from {{ source('silver', b) }}
    group by 1, 2, 3
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

blocked as (
    select cast(_ingest_ts as date) as load_date, source_system, source_table as table_name, rule, 'blocked' as action
    from {{ source('silver', 'ecom__rejected') }} cross join unnest(rule_codes) as u(rule)
),

g as (
    select load_date, source_system, table_name, rule, action, count(*) as n_rows_hit
    from (select * from flagged union all select * from blocked)
    group by 1, 2, 3, 4, 5
)

select
    g.load_date, g.source_system, g.table_name, g.rule, g.action, g.n_rows_hit,
    t.n_rows                                                         as n_rows_table,
    cast(g.n_rows_hit as double) / nullif(t.n_rows, 0)               as pct_rows,
    current_timestamp                                                as _gold_ts
from g
left join tong t on t.load_date = g.load_date and t.source_system = g.source_system and t.table_name = g.table_name
