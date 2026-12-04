{{ config(engine='MergeTree()', order_by='(hour, user)') }}
select
    toStartOfHour(event_time)                    as hour,
    coalesce(user, 'unknown')                    as user,
    countIf(vpn_event = 'login_success')         as logins,
    countIf(vpn_event = 'login_failed')          as failed_logins,
    countIf(vpn_event = 'logout')                as logouts,
    uniqExact(src_ip)                            as distinct_remote_ips
from {{ source('netobs', 'silver_events') }}
where vpn_event is not null
group by hour, user
