-- 1 dòng = 1 đơn (Olist, shop): mốc đầu tiên của mỗi trạng thái và số giờ nằm ở mỗi trạng thái
-- (= mốc trạng thái kế tiếp − mốc trạng thái này), từ silver ecom__order_status_history (data_design/05 §6).
-- status_matches_order: trạng thái cuối trong lịch sử = ecom__orders.status (R-OSE-02, chỉ xét đơn cập nhật > 24 giờ).
with h as (
    select order_key, market, source_system, status, status_ts, dq_flags,
           lead(status_ts) over (partition by order_key order by status_ts, status) as next_ts
    from {{ source('silver', 'ecom__order_status_history') }}
    where source_system in ('olist', 'shop')
),

p as (
    select
        order_key, market, source_system,
        min(case when status = 'placed' then status_ts end)      as placed_ts,
        min(case when status = 'paid' then status_ts end)        as paid_ts,
        min(case when status = 'shipped' then status_ts end)     as shipped_ts,
        min(case when status = 'delivered' then status_ts end)   as delivered_ts,
        min(case when status = 'canceled' then status_ts end)    as canceled_ts,
        min(case when status = 'returned' then status_ts end)    as returned_ts,
        sum(case when status = 'placed' then date_diff('second', status_ts, next_ts) end) / 3600.0  as hours_placed,
        sum(case when status = 'paid' then date_diff('second', status_ts, next_ts) end) / 3600.0    as hours_paid,
        sum(case when status = 'shipped' then date_diff('second', status_ts, next_ts) end) / 3600.0 as hours_shipped,
        count(*)                                                 as n_status_changes,
        max_by(status, status_ts)                                as last_history_status,
        max(status_ts)                                           as last_history_ts,
        bool_or(contains(dq_flags, 'R-OSE-01'))                  as has_backward_change
    from h
    group by 1, 2, 3
)

select
    p.*,
    o.status                                                     as order_status,
    case when o.updated_at < current_timestamp - interval '24' hour or o.source_system = 'olist'
         then p.last_history_status = o.status end              as status_matches_order,
    o.purchase_date_local,
    current_timestamp                                            as _gold_ts
from p
join {{ source('silver', 'ecom__orders') }} o on o.order_key = p.order_key
