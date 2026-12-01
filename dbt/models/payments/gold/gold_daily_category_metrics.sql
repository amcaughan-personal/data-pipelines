-- Per day and merchant category: transactions, declines and money approved, alongside refunds.
-- Only complete days: the latest day is still filling up.
with complete_days as (
    select date_trunc('day', max(event_at)) as ends_at from {{ ref('silver_transactions') }}
),

transactions as (
    select
        date(t.event_at) as day,
        t.merchant_category,
        count(*) as transactions,
        count_if(t.is_approved) as approved,
        count_if(not t.is_approved) as declined,
        sum(if(t.is_approved, t.amount, 0)) as approved_amount,
        avg(t.amount) as average_amount
    from {{ ref('silver_transactions') }} as t
    cross join complete_days as c
    where t.event_at < c.ends_at
    group by 1, 2
),

refunds as (
    select
        date(r.event_at) as day,
        r.merchant_category,
        count(*) as refunds,
        sum(r.amount) as refunded_amount
    from {{ ref('silver_refunds') }} as r
    cross join complete_days as c
    where r.event_at < c.ends_at
    group by 1, 2
)

select
    t.day,
    t.merchant_category,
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
left join refunds as r on r.day = t.day and r.merchant_category = t.merchant_category
