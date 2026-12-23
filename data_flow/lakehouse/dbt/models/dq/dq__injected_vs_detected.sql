-- Lần chạy generator × kịch bản lỗi: đã chèn (manifest) ↔ đã bắt ở silver (data_design/04 §6).
-- n_found: số event_id/session_id chèn lỗi đã có ở silver (S-LATE gửi trễ tới 48 giờ nên có thể chưa về).
-- Đạt: S-BOT >= 95 % số đã về, các kịch bản khác 100 %; chưa có gì về thì passed = NULL.
with inj as (
    select run_id, scenario, n_injected, event_ids, session_ids, started_ts, ended_ts
    from {{ source('silver', 'ecom__generator_injected') }}
),

ev_ids as (
    select i.run_id, i.scenario, u.event_id
    from inj i cross join unnest(i.event_ids) as u(event_id)
    where i.scenario not in ('S-DUP', 'S-BOT', 'S-NOID')
),

ev as (
    select e.run_id, e.scenario,
           count(x.event_id) as n_found,
           count_if(case e.scenario
                        when 'S-LATE'    then x.is_late_arrival
                        when 'S-FUTURE'  then contains(x.dq_flags, 'R-EVT-06')
                        when 'S-BADNAME' then contains(x.dq_flags, 'R-EVT-03')
                        when 'S-DRIFT'   then contains(x.dq_flags, 'R-EVT-09')
                        when 'S-UNKPROD' then coalesce(unk.exists_unk, false)
                        when 'S-ORPHAN'  then x.transaction_order_key is not null and o.order_key is null
                    end) as n_detected
    from ev_ids e
    left join {{ source('silver', 'ecom__events') }} x on x.event_id = e.event_id
    left join (select distinct event_id, true as exists_unk from {{ source('silver', 'ecom__event_items') }}
               where contains(dq_flags, 'R-EVT-07')) unk on unk.event_id = e.event_id
    left join {{ source('silver', 'ecom__orders') }} o on o.order_key = x.transaction_order_key
    group by 1, 2
),

dup as (
    -- bản lặp gửi sau bản gốc 0,5–120 giây: "đã về" = đủ >= 2 offset; bắt được = silver chỉ còn 1 dòng (PR-12)
    select i.run_id, i.scenario, count_if(r.n_offsets > 1) as n_found,
           count_if(r.n_offsets > 1 and x.n_rows = 1) as n_detected
    from inj i cross join unnest(i.event_ids) as u(event_id)
    left join (select event_id, count(*) as n_offsets from {{ source('silver', 'ecom__event_receipts') }} group by 1) r
      on r.event_id = u.event_id
    left join (select event_id, count(*) as n_rows from {{ source('silver', 'ecom__events') }} group by 1) x
      on x.event_id = u.event_id
    where i.scenario = 'S-DUP'
    group by 1, 2
),

bot as (
    select i.run_id, i.scenario, count(s.session_id) as n_found, count_if(s.is_bot) as n_detected
    from inj i cross join unnest(i.session_ids) as u(session_id)
    left join {{ source('silver', 'ecom__sessions') }} s on s.session_id = u.session_id
    where i.scenario = 'S-BOT'
    group by 1, 2
),

noid as (
    -- S-NOID không có mã để ghép: đếm bản cách ly R-EVT-01 có sent_ts trong khung giờ chạy
    select i.run_id, i.scenario, count(r.record_key) as n_found, count(r.record_key) as n_detected
    from inj i
    left join {{ source('silver', 'ecom__rejected') }} r
      on r.source_table = 'bronze.web__ga4_events' and contains(r.rule_codes, 'R-EVT-01')
     and from_iso8601_timestamp(json_extract_scalar(r.raw_record, '$.sent_ts')) between i.started_ts and i.ended_ts
    where i.scenario = 'S-NOID'
    group by 1, 2
),

kq as (
    select * from ev union all select * from dup union all select * from bot union all select * from noid
)

select
    i.run_id,
    cast(i.started_ts as date)                                               as run_date,
    i.scenario,
    i.n_injected,
    coalesce(k.n_found, 0)                                                   as n_found,
    coalesce(k.n_detected, 0)                                                as n_detected,
    cast(coalesce(k.n_detected, 0) as double) / nullif(i.n_injected, 0)      as detection_rate,
    cast(coalesce(k.n_detected, 0) as double) / nullif(k.n_found, 0)         as detection_rate_arrived,
    -- chưa có bản nào về (S-LATE trễ tới 48 giờ) -> NULL: chưa kết luận
    cast(k.n_detected as double) / nullif(k.n_found, 0)
        >= case when i.scenario = 'S-BOT' then 0.95 else 1.0 end             as passed,
    current_timestamp                                                        as _gold_ts
from inj i
left join kq k on k.run_id = i.run_id and k.scenario = i.scenario
