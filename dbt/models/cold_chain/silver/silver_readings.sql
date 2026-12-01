{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='reading_id',
        partitioned_by=['day(event_at)'],
        on_schema_change='fail',
    )
}}

-- One row per reading, with how it compares to the sensor's safe range. Each run merges in the
-- days since the last one (see macros/incremental_start_day.sql).
--
-- Freezers hold -20°C and chillers 4°C. A reading is out of range above -15°C (freezer) or 8°C
-- (chiller): worth an alert, but a door left open does that. It is critical above -10°C or
-- 10°C: the stock in that unit may be spoiling.
{% set start_day = incremental_start_day() %}

with new_rows as (
    select *
    from {{ ref('bronze_readings') }}
    {% if is_incremental() %}
    where dt >= '{{ start_day }}'
    {% endif %}
),

deduplicated as (
    select *, row_number() over (partition by reading_id order by event_at) as copy_number
    from new_rows
),

limits as (
    select 'freezer' as sensor_type, -15.0 as out_of_range_above_c, -10.0 as critical_above_c
    union all
    select 'chiller', 8.0, 10.0
)

select
    d.reading_id,
    cast(d.event_at as timestamp(6)) as event_at,
    d.sensor_id,
    d.sensor_type,
    d.store_id,
    d.temperature_c,
    coalesce(d.temperature_c > l.out_of_range_above_c, false) as is_out_of_range,
    coalesce(d.temperature_c > l.critical_above_c, false) as is_critical,
    -- What really happened, as labelled by the API: ground truth for the thresholds above.
    d.anomaly
from deduplicated as d
left join limits as l on l.sensor_type = d.sensor_type
where d.copy_number = 1
