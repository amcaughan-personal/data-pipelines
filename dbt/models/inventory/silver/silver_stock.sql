{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='stock_count_id',
        partitioned_by=['day(event_at)'],
        on_schema_change='fail',
    )
}}

-- One row per product line per daily count, with the stock's value. Each run merges in the
-- days since the last one (see macros/incremental_start_day.sql).
{% set start_day = incremental_start_day() %}

with new_rows as (
    select *
    from {{ ref('bronze_stock') }}
    {% if is_incremental() %}
    where dt >= '{{ start_day }}'
    {% endif %}
),

deduplicated as (
    select *, row_number() over (partition by product_line_id, dt order by event_at) as copy_number
    from new_rows
)

select
    product_line_id || '/' || dt as stock_count_id,
    cast(event_at as timestamp(6)) as event_at, -- when it was counted
    date(event_at) as count_date,
    product_line_id,
    department,
    store_id,
    storage_class,
    units_on_hand,
    round(unit_value, 2) as unit_value,
    round(units_on_hand * unit_value, 2) as stock_value -- in dollars, at cost
from deduplicated
where copy_number = 1
