-- Net revenue in the mart must reconcile to the silver layer to the cent.
with silver as (
    select
        sum(amount_usd) filter (where event_type = 'CAPTURED')
      - coalesce(sum(amount_usd) filter (where event_type = 'REFUNDED'), 0) as net
    from {{ ref('stg_payment_events') }}
),
mart as (
    select sum(net_usd) as net from {{ ref('merchant_daily_revenue') }}
)
select silver.net as silver_net, mart.net as mart_net
from silver, mart
where abs(silver.net - mart.net) > 0.01
