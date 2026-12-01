{{ config(materialized='table') }}

-- The stores as of the latest snapshot: one row per store.
select
    store_id,
    store_format,
    city,
    floor_area_m2,
    opened_year,
    snapshot_date as as_of
from {{ ref('bronze_stores') }}
where snapshot_date = (select max(snapshot_date) from {{ ref('bronze_stores') }})
