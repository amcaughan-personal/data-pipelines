{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='refund_id',
        partitioned_by=['day(event_at)'],
        on_schema_change='fail',
    )
}}

-- One row per refund. Each run merges in the days since the last one (see
-- macros/incremental_start_day.sql). Refunds are independent of individual transactions:
-- they join on store and time.
{% set start_day = incremental_start_day() %}

with new_rows as (
    select *
    from {{ ref('bronze_refunds') }}
    {% if is_incremental() %}
    where dt >= '{{ start_day }}'
    {% endif %}
),

deduplicated as (
    select *, row_number() over (partition by refund_id order by event_at) as copy_number
    from new_rows
)

select
    refund_id,
    cast(event_at as timestamp(6)) as event_at,
    store_id,
    store_format,
    department,
    reason,
    round(amount, 2) as amount, -- in dollars, refunded
    -- An unusually large refund, as labelled by the API.
    coalesce(anomaly = 'refund_burst', false) as is_refund_burst
from deduplicated
where copy_number = 1
