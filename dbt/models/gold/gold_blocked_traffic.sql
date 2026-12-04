{{ config(engine='MergeTree()', order_by='(hour, src_ip)') }}
select
    toStartOfHour(event_time)  as hour,
    src_ip,
    count()                    as denied_connections,
    uniqExact(dst_port)        as distinct_ports
from {{ source('netobs', 'silver_events') }}
where action = 'deny'
group by hour, src_ip
