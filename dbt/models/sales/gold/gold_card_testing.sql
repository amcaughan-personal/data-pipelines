-- How well a simple rule catches card testing (fraudsters checking stolen cards with tiny
-- charges), scored daily against the API's labels:
-- - the rule flags any charge of $1.00 or less;
-- - precision: the share of flagged charges that really were card testing;
-- - recall: the share of card-testing charges the rule flagged.
-- The latest day is left out, as it's still filling up; hours_covered shows gaps in earlier ones.
with transactions as (
    select
        date(event_at) as day,
        date_trunc('hour', event_at) as hour_start,
        amount <= 1.00 as is_flagged,
        is_card_testing
    from {{ ref('silver_transactions') }}
    where event_at < (select date_trunc('day', max(event_at)) from {{ ref('silver_transactions') }})
)

select
    day,
    count(distinct hour_start) as hours_covered, -- of 24, with transactions landed
    count_if(is_flagged) as flagged,
    count_if(is_card_testing) as card_testing,
    count_if(is_flagged and is_card_testing) as caught,
    round(cast(count_if(is_flagged and is_card_testing) as double) / nullif(count_if(is_flagged), 0), 3)
        as precision,
    round(cast(count_if(is_flagged and is_card_testing) as double) / nullif(count_if(is_card_testing), 0), 3)
        as recall
from transactions
group by 1
