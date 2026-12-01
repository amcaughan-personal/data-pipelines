-- Raw sensor readings with proper types. One row per raw row; nothing is dropped.
select
    reading_id,
    cast(from_iso8601_timestamp("timestamp") as timestamp) as event_at,
    sensor_id,
    sensor_type,
    store_id,
    calibration_offset,
    temperature_c,
    anomaly,
    -- The raw file's partition (the reading's UTC date), kept so filters on it prune files.
    dt
from {{ raw_source('cold_chain', 'readings') }}
