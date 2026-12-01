import importlib.util
import os

import pytest

pytest.importorskip("airflow")

DAG_FILE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "dags", "ledgerflow_daily.py")


@pytest.fixture(scope="module")
def dag():
    spec = importlib.util.spec_from_file_location("ledgerflow_daily", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)  # raises if the DAG file has import or definition errors
    return module.dag


def test_dag_shape(dag):
    assert dag.dag_id == "ledgerflow_daily"
    assert {t.task_id for t in dag.tasks} == {"extract_landing", "bronze_to_silver", "dbt_build"}
    assert dag.get_task("extract_landing").downstream_task_ids == {"bronze_to_silver"}
    assert dag.get_task("bronze_to_silver").downstream_task_ids == {"dbt_build"}


def test_dag_is_safe_to_backfill(dag):
    assert dag.max_active_runs == 1
    assert dag.catchup is True
    for task in dag.tasks:
        assert task.retries == 2


def test_tasks_are_templated_on_the_run_date(dag):
    for task_id in ("extract_landing", "bronze_to_silver"):
        assert "{{ ds }}" in dag.get_task(task_id).bash_command
