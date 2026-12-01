"""Daily LedgerFlow pipeline.

    extract_landing -> bronze_to_silver (Spark) -> dbt_build (models + data tests)

Each run processes one ingest date (``{{ ds }}``), so backfills are just past runs. Every step
is idempotent: Spark overwrites only that date's partition and dbt rebuilds the marts, so
retries and re-runs never double-count. dbt_build fails the run if any data test fails,
which keeps bad numbers out of the marts.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import DAG
except ImportError:  # Airflow 2.x
    from airflow import DAG
    from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("LEDGERFLOW_HOME", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA_DIR = os.environ.get("LEDGERFLOW_DATA", os.path.join(PROJECT_DIR, "data"))

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="ledgerflow_daily",
    description="Payment events: landing -> Spark silver -> dbt marts",
    schedule="0 3 * * *",  # after the processor's end-of-day file lands
    start_date=datetime(2026, 11, 25),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["payments", "spark", "dbt"],
) as dag:
    env = {"LEDGERFLOW_DATA": DATA_DIR, "PATH": os.environ.get("PATH", "")}

    # Stands in for pulling the processor's export (SFTP/S3); generates realistic raw events.
    extract_landing = BashOperator(
        task_id="extract_landing",
        bash_command=f"cd {PROJECT_DIR} && python -m ledgerflow.generate --date {{{{ ds }}}} --out {DATA_DIR}",
        env=env,
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=(
            f"cd {PROJECT_DIR} && python -m ledgerflow.bronze_to_silver "
            f"--data {DATA_DIR} --date {{{{ ds }}}} --max-quarantine-rate 0.05"
        ),
        env=env,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT_DIR}/dbt && dbt build --profiles-dir .",
        env=env,
    )

    extract_landing >> bronze_to_silver >> dbt_build
