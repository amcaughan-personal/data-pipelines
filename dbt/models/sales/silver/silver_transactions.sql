{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='transaction_id',
        partitioned_by=['day(event_at)'],
        on_schema_change='fail',
    )
}}

-- One row per transaction. Each run merges in the days since the last one (see
-- macros/incremental_start_day.sql).
{% set start_day = incremental_start_day() %}

with new_rows as (
    select *
    from {{ ref('bronze_transactions') }}
    {% if is_incremental() %}
    where dt >= '{{ start_day }}'
    {% endif %}
),

-- A merge needs one row per key. Ingest's fixed keys mean duplicates shouldn't reach raw,
-- but if they ever do, keep one.
deduplicated as (
    select *, row_number() over (partition by transaction_id order by event_at) as copy_number
    from new_rows
)

select
    transaction_id,
    cast(event_at as timestamp(6)) as event_at, -- Iceberg's timestamp precision
    store_id,
    store_format,
    department,
    card_type,
    channel,
    status,
    status = 'approved' as is_approved,
    round(amount, 2) as amount, -- in dollars, as charged
    -- The API labels injected anomalies; analysis treats the label as ground truth.
    coalesce(anomaly = 'card_testing', false) as is_card_testing
from deduplicated
where copy_number = 1
