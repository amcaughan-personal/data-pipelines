-- Raw stock counts with proper types. One row per raw row; nothing is dropped.
select
    product_line_id,
    cast(from_iso8601_timestamp("timestamp") as timestamp) as event_at,
    department,
    store_id,
    storage_class,
    unit_value,
    units_on_hand,
    -- The raw file's partition (the count's UTC date), kept so filters on it prune files.
    dt
from {{ raw_source('inventory', 'stock') }}
