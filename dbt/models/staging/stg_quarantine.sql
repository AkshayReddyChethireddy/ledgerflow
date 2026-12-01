select event_id, txn_id, reason, raw_record, cast(ingest_date as date) as ingest_date
from read_parquet('{{ var("data_dir") }}/silver/quarantine/*/*.parquet', hive_partitioning = true)
