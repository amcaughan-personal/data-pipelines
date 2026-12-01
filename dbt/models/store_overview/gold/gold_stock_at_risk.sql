-- Per complete day, store and refrigerated storage class: the stock's value, and whether a
-- unit holding it went critical that day (from cold_chain; see silver_readings). Frozen stock
-- is in freezers, chilled stock in chillers. Value at risk is the whole class's stock on a day
-- with any critical hour: a store doesn't know which unit holds which line.
with critical_hours as (
    select
        date(hour_start) as day,
        store_id,
        case sensor_type when 'freezer' then 'frozen' when 'chiller' then 'chilled' end as storage_class,
        count_if(critical_readings > 0) as critical_hours
    from {{ ref('gold_hourly_temperatures') }}
    where hour_start < (select date_trunc('day', max(hour_start)) from {{ ref('gold_hourly_temperatures') }})
    group by 1, 2, 3
)

select
    s.count_date as day,
    s.store_id,
    s.storage_class,
    s.stock_value,
    coalesce(c.critical_hours, 0) as critical_hours,
    if(coalesce(c.critical_hours, 0) > 0, s.stock_value, 0) as stock_value_at_risk
from {{ ref('gold_daily_stock') }} as s
-- Only days the cold chain has covered completely.
join (select distinct day from critical_hours) as covered on covered.day = s.count_date
left join critical_hours as c
    on c.day = s.count_date and c.store_id = s.store_id and c.storage_class = s.storage_class
where s.storage_class in ('frozen', 'chilled')
