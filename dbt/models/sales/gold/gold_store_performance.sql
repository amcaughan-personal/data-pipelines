-- Each store over the 30 days before the latest one: volume, money approved and decline rate,
-- refunds, alongside its format, city and size. Stores with no activity still appear.
-- hours_covered, the same for every store, shows how much of the 30 days the totals cover.
with period as (
    select
        date_trunc('day', max(event_at)) - interval '30' day as starts_at,
        date_trunc('day', max(event_at)) as ends_at
    from {{ ref('silver_transactions') }}
),

coverage as (
    select count(distinct date_trunc('hour', t.event_at)) as hours_covered
    from {{ ref('silver_transactions') }} as t
    cross join period as p
    where t.event_at >= p.starts_at and t.event_at < p.ends_at
),

transactions as (
    select
        t.store_id,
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
        r.store_id,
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
    m.store_id,
    m.store_format,
    m.city,
    m.floor_area_m2,
    v.hours_covered, -- of 720, with transactions landed
    coalesce(t.transactions, 0) as transactions,
    round(coalesce(t.approved_amount, 0), 2) as approved_amount,
    round(coalesce(t.approved_amount, 0) / nullif(m.floor_area_m2, 0), 2) as approved_amount_per_m2,
    round(cast(t.declined as double) / nullif(t.transactions, 0), 4) as decline_rate,
    coalesce(r.refunds, 0) as refunds,
    round(coalesce(r.refunded_amount, 0), 2) as refunded_amount,
    round(coalesce(r.refunded_amount, 0) / nullif(t.approved_amount, 0), 4) as refund_ratio,
    coalesce(r.fraud_refunds, 0) as fraud_refunds,
    coalesce(r.refund_bursts, 0) as refund_bursts
from {{ ref('silver_stores') }} as m
cross join coverage as v
left join transactions as t on t.store_id = m.store_id
left join refunds as r on r.store_id = m.store_id
