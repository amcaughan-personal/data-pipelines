-- Every transaction and refund moves money: an amount of zero or less means the source is wrong.
select 'transaction' as kind, cast(transaction_id as varchar) as id, amount
from {{ ref('silver_transactions') }}
where amount <= 0
union all
select 'refund', cast(refund_id as varchar), amount
from {{ ref('silver_refunds') }}
where amount <= 0
