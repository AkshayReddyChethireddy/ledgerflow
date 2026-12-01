-- A transaction can never be refunded for more than was captured.
select txn_id, captured_usd, refunded_usd
from {{ ref('fct_transactions') }}
where refunded_usd > captured_usd + 0.01
