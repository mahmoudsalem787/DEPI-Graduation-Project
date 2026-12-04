{{ config(engine='MergeTree()', order_by='(hour, src_ip)') }}
select
    toStartOfHour(event_time)         as hour,
    src_ip,
    count()                           as flows,
    sum(coalesce(bytes, 0))           as total_bytes,
    sum(coalesce(packets, 0))         as total_packets,
    uniqExact(dst_ip)                 as distinct_destinations
from {{ source('netobs', 'silver_events') }}
where dst_ip is not null
group by hour, src_ip
