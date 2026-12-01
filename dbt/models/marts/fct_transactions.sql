-- One row per transaction, built from its event history. Events for one transaction can
-- land on different ingest dates (late captures and refunds), so state is derived from the
-- full event set by event time, not by the day the events arrived.
with events as (
    select * from {{ ref('stg_payment_events') }}
),

rollup as (
    select
        txn_id,
        any_value(merchant_id)                                           as merchant_id,
        any_value(currency)                                              as currency,
        any_value(card_country)                                          as card_country,
        min(event_ts) filter (where event_type = 'AUTHORIZED')           as authorized_at,
        max(event_ts) filter (where event_type = 'CAPTURED')             as captured_at,
        max(event_ts) filter (where event_type = 'REFUNDED')             as refunded_at,
        coalesce(sum(amount_usd) filter (where event_type = 'AUTHORIZED'), 0) as authorized_usd,
        coalesce(sum(amount_usd) filter (where event_type = 'CAPTURED'), 0)   as captured_usd,
        coalesce(sum(amount_usd) filter (where event_type = 'REFUNDED'), 0)   as refunded_usd,
        bool_or(event_type = 'FAILED')                                   as has_failure,
        arg_max(event_type, event_ts)                                    as latest_event_type
    from events
    group by txn_id
)

select
    txn_id,
    merchant_id,
    currency,
    card_country,
    authorized_at,
    captured_at,
    refunded_at,
    cast(coalesce(authorized_at, captured_at) as date) as txn_date,
    authorized_usd,
    captured_usd,
    refunded_usd,
    captured_usd - refunded_usd as net_usd,
    case
        when has_failure                          then 'FAILED'
        when refunded_usd >= captured_usd
             and captured_usd > 0                 then 'REFUNDED'
        when refunded_usd > 0                     then 'PARTIALLY_REFUNDED'
        when captured_at is not null              then 'CAPTURED'
        else 'AUTHORIZED_ONLY'
    end as status,
    card_country <> 'US' as is_cross_border
from rollup
