-- Per day, store and storage class: product lines counted, units on hand and their value.
select
    count_date,
    store_id,
    storage_class,
    count(*) as product_lines,
    sum(units_on_hand) as units_on_hand,
    round(sum(stock_value), 2) as stock_value
from {{ ref('silver_stock') }}
group by 1, 2, 3
