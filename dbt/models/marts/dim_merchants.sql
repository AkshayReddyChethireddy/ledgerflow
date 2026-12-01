select
    m.*,
    count(t.txn_id)               as lifetime_txns,
    coalesce(sum(t.net_usd), 0)   as lifetime_net_usd,
    min(t.txn_date)               as first_txn_date,
    max(t.txn_date)               as last_txn_date
from {{ ref('stg_merchants') }} m
left join {{ ref('fct_transactions') }} t using (merchant_id)
group by all
