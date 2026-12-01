-- Every daily stores snapshot, with proper types. One row per store per snapshot.
select
    store_id,
    store_format,
    city,
    floor_area_m2,
    opened_year,
    date(snapshot_date) as snapshot_date
from {{ raw_source('sales', 'stores') }}
