import json
from datetime import date

from pyspark.sql import functions as F

from ledgerflow import generate
from ledgerflow.bronze_to_silver import RAW_SCHEMA, dedupe, run, to_silver, validate


def _fx(spark):
    return spark.createDataFrame(
        [("2026-12-01", "USD", "1.0"), ("2026-12-01", "EUR", "1.10")],
        ["rate_date", "currency", "rate_to_usd"],
    )


def _raw(spark, rows):
    cols = [f.name for f in RAW_SCHEMA.fields]
    return spark.createDataFrame([tuple(r.get(c) for c in cols) for r in rows], RAW_SCHEMA)


def _evt(**kw):
    base = {"event_id": "e1", "txn_id": "t1", "merchant_id": "M0001", "event_type": "CAPTURED",
            "amount": "10.00", "currency": "USD", "card_country": "US",
            "event_ts": "2026-12-01T10:00:00Z", "_corrupt_record": None}
    return {**base, **kw}


def test_validate_routes_each_bad_record_to_quarantine_with_reason(spark):
    raw = _raw(spark, [
        _evt(event_id="ok"),
        _evt(event_id="neg", amount="-1.00"),
        _evt(event_id="zero", amount="0"),
        _evt(event_id="ccy", currency="XYZ"),
        _evt(event_id="ts", event_ts="yesterday"),
        _evt(event_id="type", event_type="CHARGEBACK"),
        _evt(event_id="noid", txn_id=None),
        _evt(event_id=None, _corrupt_record="{broken"),
    ])
    valid, quarantined = validate(raw, _fx(spark))

    assert [r.event_id for r in valid.collect()] == ["ok"]
    reasons = {r.event_id: r.reason for r in quarantined.collect()}
    assert reasons == {
        "neg": "invalid_amount", "zero": "invalid_amount", "ccy": "unknown_currency",
        "ts": "invalid_timestamp", "type": "unknown_event_type", "noid": "missing_id",
        None: "malformed_json",
    }


def test_dedupe_keeps_one_row_per_event_id(spark):
    raw = _raw(spark, [_evt(event_id="a"), _evt(event_id="a"), _evt(event_id="b")])
    valid, _ = validate(raw, _fx(spark))
    assert sorted(r.event_id for r in dedupe(valid).collect()) == ["a", "b"]


def test_to_silver_converts_to_usd(spark):
    raw = _raw(spark, [_evt(event_id="eur", amount="100.00", currency="EUR")])
    valid, _ = validate(raw, _fx(spark))
    row = to_silver(valid, _fx(spark), "2026-12-01").collect()[0]
    assert float(row.amount_usd) == 110.00
    assert str(row.ingest_date) == "2026-12-01"


def test_rerunning_a_day_is_idempotent(spark, tmp_path):
    day = date(2026, 12, 1)
    generate.write_merchants(tmp_path)
    generate.write_fx_rates(tmp_path, day)
    generate.generate_day(tmp_path, day, n_txns=300)

    first = run(str(tmp_path), day.isoformat(), spark)
    second = run(str(tmp_path), day.isoformat(), spark)

    silver = spark.read.parquet(str(tmp_path / "silver" / "payment_events"))
    assert first == second
    assert silver.count() == first.valid_rows
    assert silver.select("event_id").distinct().count() == silver.count()
    # 300 transactions -> exactly 300 authorizations survive dedupe and validation
    assert silver.where(F.col("event_type") == "AUTHORIZED").count() == 300

    metrics = json.loads((tmp_path / "metrics" / "2026-12-01.json").read_text())
    assert metrics["quarantined_rows"] == 14  # 13 planted bad records + 1 truncated line
    assert metrics["duplicates_removed"] > 0
