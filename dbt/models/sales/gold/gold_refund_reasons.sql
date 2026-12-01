-- Per day and refund reason: how many refunds, how much money, and how many were unusually
-- large (refund bursts). Only complete days.
with refunds as (
    select *
    from {{ ref('silver_refunds') }}
    where event_at < (select date_trunc('day', max(event_at)) from {{ ref('silver_refunds') }})
)

select
    date(event_at) as day,
    reason,
    count(*) as refunds,
    round(sum(amount), 2) as refunded_amount,
    round(avg(amount), 2) as average_amount,
    count_if(is_refund_burst) as refund_bursts
from refunds
group by 1, 2
