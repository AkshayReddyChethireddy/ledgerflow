-- Daily merchant risk signals for an ops review queue. Volume spikes need at least five
-- prior days of history so a new merchant's second day is not flagged.
with daily as (
    select * from {{ ref('merchant_daily_revenue') }}
),

with_baseline as (
    select
        *,
        avg(txn_count)    over (partition by merchant_id order by txn_date rows between 7 preceding and 1 preceding) as avg_txn_7d,
        stddev_pop(txn_count) over (partition by merchant_id order by txn_date rows between 7 preceding and 1 preceding) as sd_txn_7d,
        count(*)  over (partition by merchant_id order by txn_date rows between 7 preceding and 1 preceding) as baseline_days
    from daily
)

select
    txn_date,
    merchant_id,
    merchant_name,
    case
        when refund_rate >= {{ var('refund_rate_alert') }} then 'HIGH_REFUND_RATE'
        when baseline_days >= 5 and sd_txn_7d > 0 and (txn_count - avg_txn_7d) / sd_txn_7d >= 3 then 'VOLUME_SPIKE'
        when failed_count >= 5 then 'FAILURE_CLUSTER'
    end as alert_type,
    txn_count,
    refund_rate,
    failed_count
from with_baseline
where refund_rate >= {{ var('refund_rate_alert') }}
   or (baseline_days >= 5 and sd_txn_7d > 0 and (txn_count - avg_txn_7d) / sd_txn_7d >= 3)
   or failed_count >= 5
