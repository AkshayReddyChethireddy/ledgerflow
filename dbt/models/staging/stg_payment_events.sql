-- Validated, de-duplicated events written by the Spark bronze_to_silver job.
select
    event_id,
    txn_id,
    merchant_id,
    event_type,
    cast(amount as decimal(18, 2))     as amount,
    currency,
    cast(amount_usd as decimal(18, 2)) as amount_usd,
    card_country,
    cast(event_ts as timestamp)        as event_ts,
    cast(ingest_date as date)          as ingest_date
from read_parquet('{{ var("data_dir") }}/silver/payment_events/*/*.parquet', hive_partitioning = true)
