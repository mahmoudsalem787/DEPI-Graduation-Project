{{ config(engine='MergeTree()', order_by='(hour, rule)') }}
select
    toStartOfHour(alert_time)  as hour,
    rule,
    severity,
    count()                    as alerts,
    uniqExact(src_ip)          as distinct_sources
from {{ source('netobs', 'alerts') }}
group by hour, rule, severity
