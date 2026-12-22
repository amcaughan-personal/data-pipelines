-- Per day and department: transactions, declines and money approved, alongside refunds.
-- The latest day is left out, as it's still filling up. Earlier days can have gaps too (hours when
-- the cluster was down and nobody backfilled): hours_covered says how much of the day the totals
-- cover.
with finished_days as (
    select date_trunc('day', max(event_at)) as ends_at from {{ ref('silver_transactions') }}
),

-- Every hour has transactions and refunds, so an hour without them wasn't landed.
transaction_hours as (
    select date(event_at) as day, count(distinct date_trunc('hour', event_at)) as hours
    from {{ ref('silver_transactions') }}
    group by 1
),

refund_hours as (
    select date(event_at) as day, count(distinct date_trunc('hour', event_at)) as hours
    from {{ ref('silver_refunds') }}
    group by 1
),

transactions as (
    select
        date(t.event_at) as day,
        t.department,
        count(*) as transactions,
        count_if(t.is_approved) as approved,
        count_if(not t.is_approved) as declined,
        sum(if(t.is_approved, t.amount, 0)) as approved_amount,
        avg(t.amount) as average_amount
    from {{ ref('silver_transactions') }} as t
    cross join finished_days as c
    where t.event_at < c.ends_at
    group by 1, 2
),

refunds as (
    select
        date(r.event_at) as day,
        r.department,
        count(*) as refunds,
        sum(r.amount) as refunded_amount
    from {{ ref('silver_refunds') }} as r
    cross join finished_days as c
    where r.event_at < c.ends_at
    group by 1, 2
)

select
    t.day,
    t.department,
    least(th.hours, coalesce(rh.hours, 0)) as hours_covered, -- of 24, with both feeds landed
    t.transactions,
    t.approved,
    t.declined,
    round(cast(t.declined as double) / t.transactions, 4) as decline_rate,
    round(t.approved_amount, 2) as approved_amount,
    round(t.average_amount, 2) as average_amount,
    coalesce(r.refunds, 0) as refunds,
    round(coalesce(r.refunded_amount, 0), 2) as refunded_amount,
    -- Refunded money as a share of money approved that day.
    round(coalesce(r.refunded_amount, 0) / nullif(t.approved_amount, 0), 4) as refund_ratio
from transactions as t
join transaction_hours as th on th.day = t.day
left join refund_hours as rh on rh.day = t.day
left join refunds as r on r.day = t.day and r.department = t.department
