-- Per day and refund reason: how many refunds, how much money, and how many were unusually
-- large (refund bursts). The latest day is left out, as it's still filling up; hours_covered
-- shows gaps in earlier ones.
with refunds as (
    select *
    from {{ ref('silver_refunds') }}
    where event_at < (select date_trunc('day', max(event_at)) from {{ ref('silver_refunds') }})
),

hours as (
    select date(event_at) as day, count(distinct date_trunc('hour', event_at)) as hours_covered
    from refunds
    group by 1
)

select
    date(r.event_at) as day,
    r.reason,
    max(h.hours_covered) as hours_covered, -- of 24, with refunds landed
    count(*) as refunds,
    round(sum(amount), 2) as refunded_amount,
    round(avg(amount), 2) as average_amount,
    count_if(is_refund_burst) as refund_bursts
from refunds as r
join hours as h on h.day = date(r.event_at)
group by 1, 2
