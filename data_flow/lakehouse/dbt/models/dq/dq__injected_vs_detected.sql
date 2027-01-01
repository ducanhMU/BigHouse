-- Lần chạy generator × kịch bản lỗi: đã chèn (manifest) ↔ đã bắt ở silver (data_design/04 §6).
-- n_found: số event_id/session_id chèn lỗi đã có ở silver (S-LATE gửi trễ tới 48 giờ nên có thể chưa về).
-- Đạt: S-BOT >= 95 % số đã về, các kịch bản khác 100 %; chưa có gì về thì passed = NULL.
-- Bộ nhớ: chỉ xét lượt sinh {{ var('dq_inject_days', 14) }} ngày gần nhất (khớp thời gian giữ sự kiện sống),
-- và lọc bảng lớn theo tập mã bị chèn (semi-join) TRƯỚC khi gom nhóm. Trước 01/01/2027 model gom cả
-- ecom__events/ecom__event_receipts theo event_id rồi mới join => vượt 2 GB/query khi bảng tới ~29 triệu dòng.
with inj as (
    select run_id, scenario, n_injected, event_ids, session_ids, started_ts, ended_ts
    from {{ source('silver', 'ecom__generator_injected') }}
    where started_ts >= current_timestamp - interval '{{ var('dq_inject_days', 14) }}' day
),

ev_ids as (
    select i.run_id, i.scenario, u.event_id
    from inj i cross join unnest(i.event_ids) as u(event_id)
    where i.scenario not in ('S-BOT', 'S-NOID')
),

ids as (select distinct event_id from ev_ids),

x as (
    select event_id, is_late_arrival, dq_flags, transaction_order_key, count(*) over (partition by event_id) as n_rows
    from {{ source('silver', 'ecom__events') }}
    where event_id in (select event_id from ids)
),

unk as (
    select distinct event_id
    from {{ source('silver', 'ecom__event_items') }}
    where event_id in (select event_id from ids) and contains(dq_flags, 'R-EVT-07')
),

rc as (
    select event_id, count(*) as n_offsets
    from {{ source('silver', 'ecom__event_receipts') }}
    where event_id in (select event_id from ids)
    group by 1
),

o as (
    select order_key
    from {{ source('silver', 'ecom__orders') }}
    where order_key in (select transaction_order_key from x where transaction_order_key is not null)
),

ev as (
    select e.run_id, e.scenario,
           count(x.event_id) as n_found,
           count_if(case e.scenario
                        when 'S-LATE'    then x.is_late_arrival
                        when 'S-FUTURE'  then contains(x.dq_flags, 'R-EVT-06')
                        when 'S-BADNAME' then contains(x.dq_flags, 'R-EVT-03')
                        when 'S-DRIFT'   then contains(x.dq_flags, 'R-EVT-09')
                        when 'S-UNKPROD' then unk.event_id is not null
                        when 'S-ORPHAN'  then x.transaction_order_key is not null and o.order_key is null
                    end) as n_detected
    from ev_ids e
    left join (select distinct event_id, is_late_arrival, dq_flags, transaction_order_key from x) x on x.event_id = e.event_id
    left join unk on unk.event_id = e.event_id
    left join o on o.order_key = x.transaction_order_key
    where e.scenario <> 'S-DUP'
    group by 1, 2
),

dup as (
    -- bản lặp gửi sau bản gốc 0,5–120 giây: "đã về" = đủ >= 2 offset; bắt được = silver chỉ còn 1 dòng (PR-12)
    select e.run_id, e.scenario, count_if(rc.n_offsets > 1) as n_found,
           count_if(rc.n_offsets > 1 and xr.n_rows = 1) as n_detected
    from ev_ids e
    left join rc on rc.event_id = e.event_id
    left join (select distinct event_id, n_rows from x) xr on xr.event_id = e.event_id
    where e.scenario = 'S-DUP'
    group by 1, 2
),

bot as (
    select i.run_id, i.scenario, count(s.session_id) as n_found, count_if(s.is_bot) as n_detected
    from inj i cross join unnest(i.session_ids) as u(session_id)
    left join (
        select session_id, is_bot from {{ source('silver', 'ecom__sessions') }}
        where session_id in (select u2.session_id from inj i2 cross join unnest(i2.session_ids) as u2(session_id)
                             where i2.scenario = 'S-BOT')
    ) s on s.session_id = u.session_id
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
