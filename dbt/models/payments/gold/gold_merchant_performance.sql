-- Each merchant over the last 30 complete days: volume, money approved and decline rate,
-- refunds, alongside where it is and its risk tier. Merchants with no activity still appear.
with period as (
    select
        date_trunc('day', max(event_at)) - interval '30' day as starts_at,
        date_trunc('day', max(event_at)) as ends_at
    from {{ ref('silver_transactions') }}
),

transactions as (
    select
        t.merchant_id,
        count(*) as transactions,
        sum(if(t.is_approved, t.amount, 0)) as approved_amount,
        count_if(not t.is_approved) as declined
    from {{ ref('silver_transactions') }} as t
    cross join period as p
    where t.event_at >= p.starts_at and t.event_at < p.ends_at
    group by 1
),

refunds as (
    select
        r.merchant_id,
        count(*) as refunds,
        sum(r.amount) as refunded_amount,
        count_if(r.reason = 'fraud') as fraud_refunds,
        count_if(r.is_refund_burst) as refund_bursts
    from {{ ref('silver_refunds') }} as r
    cross join period as p
    where r.event_at >= p.starts_at and r.event_at < p.ends_at
    group by 1
)

select
    m.merchant_id,
    m.merchant_category,
    m.city,
    m.risk_tier,
    coalesce(t.transactions, 0) as transactions,
    round(coalesce(t.approved_amount, 0), 2) as approved_amount,
    round(cast(t.declined as double) / nullif(t.transactions, 0), 4) as decline_rate,
    coalesce(r.refunds, 0) as refunds,
    round(coalesce(r.refunded_amount, 0), 2) as refunded_amount,
    round(coalesce(r.refunded_amount, 0) / nullif(t.approved_amount, 0), 4) as refund_ratio,
    coalesce(r.fraud_refunds, 0) as fraud_refunds,
    coalesce(r.refund_bursts, 0) as refund_bursts
from {{ ref('silver_merchants') }} as m
left join transactions as t on t.merchant_id = m.merchant_id
left join refunds as r on r.merchant_id = m.merchant_id
