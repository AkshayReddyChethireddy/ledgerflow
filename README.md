# LedgerFlow

Batch data pipeline for card-payment events: messy processor exports land as JSON, a PySpark job
validates and de-duplicates them into a silver layer, and dbt builds tested marts for finance and
risk teams. Airflow runs it daily and backfills past days.

```mermaid
flowchart LR
    L[Landing<br/>raw JSONL per day] --> S[PySpark<br/>bronze_to_silver]
    S -->|valid, deduped,<br/>USD-normalized| SV[(Silver parquet<br/>partitioned by ingest_date)]
    S -->|bad rows + reason| Q[(Quarantine)]
    SV --> D[dbt on DuckDB]
    D --> F[fct_transactions]
    D --> M[merchant_daily_revenue]
    D --> R[merchant_risk_alerts]
    A[Airflow DAG] -. orchestrates .-> L & S & D
```

## What it handles

The generator produces data the way a payment processor's webhook feed actually looks, and the
pipeline is built around those problems:

| Problem in the raw feed | How the pipeline deals with it |
|---|---|
| Webhook retries send the same event twice | De-duplicated on `event_id` with a window function |
| Captures and refunds arrive on a later day than the authorization | Transaction state is rebuilt from the full event history by event time, not by arrival day |
| Negative amounts, unknown currencies, bad timestamps, missing IDs, truncated JSON lines | Routed to a quarantine table with a `reason`; the run fails if more than 5% of a day is quarantined |
| Five currencies | Converted to USD with that day's FX rates (broadcast join) |
| Re-running a day after a fix | Spark overwrites only that `ingest_date` partition (dynamic partition overwrite), so re-runs never double-count |

## Layers

**Spark (`ledgerflow/bronze_to_silver.py`)**: reads JSON with an explicit schema in permissive mode,
validates, de-duplicates, converts currency, and writes partitioned Parquet plus per-run metrics
(`raw_rows`, `valid_rows`, `duplicates_removed`, `quarantined_rows`).

**dbt (`dbt/`)** on DuckDB, reading the silver Parquet directly:

| Model | Grain | Purpose |
|---|---|---|
| `stg_payment_events`, `stg_merchants`, `stg_quarantine` | event / merchant | Typed staging views |
| `fct_transactions` | transaction | Lifecycle status (captured, refunded, partially refunded, failed), USD amounts, cross-border flag |
| `dim_merchants` | merchant | Reference data plus lifetime volume |
| `merchant_daily_revenue` | merchant × day | Gross, refunds, net, refund rate, failure count |
| `merchant_risk_alerts` | merchant × day | High refund rate, failure clusters, and volume spikes (≥ 3σ over the trailing 7 days) |

**Data tests (24)**: uniqueness, not-null, accepted values, referential integrity, a uniqueness
check on `(txn_date, merchant_id)`, refunds never exceeding captures, and a reconciliation test
that fails the build if mart revenue differs from the silver layer by more than a cent.

**Airflow (`dags/ledgerflow_daily.py`)**: `extract_landing → bronze_to_silver → dbt_build`,
templated on `{{ ds }}`, with retries, `catchup` for backfills and `max_active_runs=1`. Tested on
Airflow 3.4; also imports on Airflow 2.x.

## Run it

Needs Python 3.11+ and Java 17+ (for Spark).

```bash
pip install -r requirements.txt
make run DATE=2026-12-01                       # one day: generate -> Spark -> dbt build
make backfill FROM=2026-11-25 TO=2026-12-01    # a week of history
```

Query the results:

```bash
python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb').sql('select * from merchant_risk_alerts order by txn_date desc limit 10'))"
```

With Airflow:

```bash
pip install -r requirements-airflow.txt
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags LEDGERFLOW_HOME=$PWD
airflow dags test ledgerflow_daily 2026-12-02
```

## Tests

```bash
pytest -q tests                         # Spark transforms, idempotent re-runs, generator, DAG structure
cd dbt && dbt build --profiles-dir .    # models + 24 data tests
```

CI runs the unit tests, a 7-day backfill with every dbt test, and the DAG tests on each push.

## Layout

```
ledgerflow/generate.py           synthetic processor feed (deterministic per seed and date)
ledgerflow/bronze_to_silver.py   Spark validation, dedupe, FX, partitioned writes, run metrics
dbt/models/staging/              typed views over silver Parquet and reference data
dbt/models/marts/                transactions, merchants, daily revenue, risk alerts
dbt/tests/                       reconciliation and business-rule tests
dags/ledgerflow_daily.py         Airflow orchestration
tests/                           pytest suite
```
