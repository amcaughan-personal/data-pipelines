-- Each store over the 7 days before the latest one, from all three pipelines side by side: what it
-- sold and refunded (sales), how its freezers and chillers held up (cold_chain), and the stock
-- it holds and had at risk (inventory). Stores with no activity in a pipeline still appear.
-- The hours_covered columns, the same for every store, show how much of the 7 days was landed.
with period as (
    select
        date_trunc('day', max(event_at)) - interval '7' day as starts_at,
        date_trunc('day', max(event_at)) as ends_at
    from {{ ref('silver_transactions') }}
),

sales_coverage as (
    select count(distinct date_trunc('hour', t.event_at)) as hours_covered
    from {{ ref('silver_transactions') }} as t
    cross join period as p
    where t.event_at >= p.starts_at and t.event_at < p.ends_at
),

cold_chain_coverage as (
    select count(distinct h.hour_start) as hours_covered
    from {{ ref('gold_hourly_temperatures') }} as h
    cross join period as p
    where h.hour_start >= p.starts_at and h.hour_start < p.ends_at
),

sales as (
    select
        t.store_id,
        sum(if(t.is_approved, t.amount, 0)) as approved_amount
    from {{ ref('silver_transactions') }} as t
    cross join period as p
    where t.event_at >= p.starts_at and t.event_at < p.ends_at
    group by 1
),

refunds as (
    select r.store_id, sum(r.amount) as refunded_amount
    from {{ ref('silver_refunds') }} as r
    cross join period as p
    where r.event_at >= p.starts_at and r.event_at < p.ends_at
    group by 1
),

temperatures as (
    select
        h.store_id,
        count_if(h.out_of_range_readings > 0) as out_of_range_hours,
        count_if(h.critical_readings > 0) as critical_hours
    from {{ ref('gold_hourly_temperatures') }} as h
    cross join period as p
    where h.hour_start >= p.starts_at and h.hour_start < p.ends_at
    group by 1
),

stock as (
    select
        a.store_id,
        sum(a.stock_value_at_risk) as stock_value_at_risk
    from {{ ref('gold_stock_at_risk') }} as a
    cross join period as p
    where a.day >= date(p.starts_at) and a.day < date(p.ends_at)
    group by 1
),

latest_stock as (
    select store_id, sum(stock_value) as stock_value
    from {{ ref('gold_daily_stock') }}
    where count_date = (select max(count_date) from {{ ref('gold_daily_stock') }})
    group by 1
)

select
    st.store_id,
    st.store_format,
    st.city,
    sc.hours_covered as sales_hours_covered, -- of 168
    cc.hours_covered as cold_chain_hours_covered, -- of 168
    round(coalesce(s.approved_amount, 0), 2) as approved_amount,
    round(coalesce(r.refunded_amount, 0) / nullif(s.approved_amount, 0), 4) as refund_ratio,
    coalesce(t.out_of_range_hours, 0) as out_of_range_hours,
    coalesce(t.critical_hours, 0) as critical_hours,
    round(coalesce(l.stock_value, 0), 2) as stock_value,
    round(coalesce(k.stock_value_at_risk, 0), 2) as stock_value_at_risk
from {{ ref('silver_stores') }} as st
cross join sales_coverage as sc
cross join cold_chain_coverage as cc
left join sales as s on s.store_id = st.store_id
left join refunds as r on r.store_id = st.store_id
left join temperatures as t on t.store_id = st.store_id
left join stock as k on k.store_id = st.store_id
left join latest_stock as l on l.store_id = st.store_id
