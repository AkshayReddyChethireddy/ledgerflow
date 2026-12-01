import pytest


@pytest.fixture(scope="session")
def spark():
    from ledgerflow.bronze_to_silver import build_spark

    s = build_spark("ledgerflow-tests")
    yield s
    s.stop()
