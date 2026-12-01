-- Per store, sensor type and hour: readings, the warmest and average temperature, and how many
-- readings were out of range or critical. The latest hour may still be filling up.
select
    date_trunc('hour', event_at) as hour_start,
    store_id,
    sensor_type,
    count(*) as readings,
    round(max(temperature_c), 2) as max_temperature_c,
    round(avg(temperature_c), 2) as average_temperature_c,
    count_if(is_out_of_range) as out_of_range_readings,
    count_if(is_critical) as critical_readings
from {{ ref('silver_readings') }}
group by 1, 2, 3
