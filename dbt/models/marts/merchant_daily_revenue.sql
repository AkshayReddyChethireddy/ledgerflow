select
    t.txn_date,
    t.merchant_id,
    m.merchant_name,
    m.category,
    count(*)                                                    as txn_count,
    count(*) filter (where t.status = 'FAILED')                 as failed_count,
    sum(t.captured_usd)                                         as gross_usd,
    sum(t.refunded_usd)                                         as refunded_usd,
    sum(t.net_usd)                                              as net_usd,
    round(sum(t.refunded_usd) / nullif(sum(t.captured_usd), 0), 4) as refund_rate,
    round(avg(case when t.is_cross_border then 1.0 else 0.0 end), 4) as cross_border_share
from {{ ref('fct_transactions') }} t
join {{ ref('stg_merchants') }} m using (merchant_id)
group by all
