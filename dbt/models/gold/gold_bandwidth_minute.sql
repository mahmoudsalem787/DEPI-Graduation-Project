{{ config(engine='MergeTree()', order_by='(minute, source_type)') }}
select
    toStartOfMinute(event_time)  as minute,
    source_type,
    count()                      as events,
    sum(coalesce(bytes, 0))      as total_bytes,
    sum(coalesce(packets, 0))    as total_packets
from {{ source('netobs', 'silver_events') }}
group by minute, source_type
