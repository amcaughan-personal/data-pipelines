-- Per sensor and day before the latest one: how many readings arrived (288 is all of them, one every 5
-- minutes), and how many were out of range or critical, next to the API's labels of what
-- really happened (doors left open, compressor failures). Checks the thresholds in
-- silver_readings: a critical reading that isn't a compressor failure is a false alarm.
with readings as (
    select *
    from {{ ref('silver_readings') }}
    where event_at < (select date_trunc('day', max(event_at)) from {{ ref('silver_readings') }})
)

select
    date(event_at) as day,
    sensor_id,
    sensor_type,
    store_id,
    count(*) as readings,
    round(count(*) / 288.0, 3) as completeness,
    count_if(is_out_of_range) as out_of_range_readings,
    count_if(is_critical) as critical_readings,
    count_if(anomaly = 'door_open') as door_openings,
    count_if(anomaly = 'compressor_failure') as compressor_failures,
    count_if(is_critical and coalesce(anomaly, '') <> 'compressor_failure') as false_critical_alarms
from readings
group by 1, 2, 3, 4
