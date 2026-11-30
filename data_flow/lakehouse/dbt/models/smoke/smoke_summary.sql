-- gold.smoke_summary: mẫu model gold (tổng hợp từ silver)
select
    orderstatus,
    count(*)           as orders,
    sum(totalprice)    as revenue,
    max(_ingest_ts)    as last_ingest_ts
from {{ source('silver', 'smoke') }}
group by orderstatus
