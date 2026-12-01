"""Spark job: raw landing events (bronze) -> validated, de-duplicated events (silver).

For one ingest date it:
  1. reads newline-delimited JSON with an explicit schema (malformed lines are kept, not dropped),
  2. validates every record and routes failures to a quarantine table with a reason,
  3. de-duplicates webhook retries on ``event_id``,
  4. converts amounts to USD using that day's FX rates,
  5. overwrites only that ingest date's partition, so re-running a day is idempotent.

It also writes a small run-metrics JSON that the orchestrator checks before publishing.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

RAW_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("txn_id", T.StringType()),
    T.StructField("merchant_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("amount", T.StringType()),
    T.StructField("currency", T.StringType()),
    T.StructField("card_country", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])

EVENT_TYPES = ["AUTHORIZED", "CAPTURED", "REFUNDED", "FAILED"]


@dataclass
class RunMetrics:
    ingest_date: str
    raw_rows: int
    valid_rows: int
    duplicates_removed: int
    quarantined_rows: int

    @property
    def quarantine_rate(self) -> float:
        return self.quarantined_rows / self.raw_rows if self.raw_rows else 0.0


def build_spark(app: str = "ledgerflow-bronze-to-silver") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.schema(RAW_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
        .cache()  # Spark requires caching before filtering on the corrupt-record column
    )


def validate(raw: DataFrame, fx: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split raw events into (valid, quarantined). Quarantined rows carry a ``reason``."""
    known_ccy = fx.select("currency").distinct().withColumn("_ccy_ok", F.lit(True))

    typed = (
        raw.withColumn("amount_dec", F.col("amount").cast(T.DecimalType(18, 2)))
        .withColumn("event_ts_parsed", F.to_timestamp("event_ts"))
        .join(F.broadcast(known_ccy), on="currency", how="left")
    )

    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_json"))
        .when(F.col("event_id").isNull() | F.col("txn_id").isNull() | F.col("merchant_id").isNull(),
              F.lit("missing_id"))
        .when(~F.col("event_type").isin(EVENT_TYPES), F.lit("unknown_event_type"))
        .when(F.col("amount_dec").isNull() | (F.col("amount_dec") <= 0), F.lit("invalid_amount"))
        .when(F.col("_ccy_ok").isNull(), F.lit("unknown_currency"))
        .when(F.col("event_ts_parsed").isNull(), F.lit("invalid_timestamp"))
    )
    flagged = typed.withColumn("reason", reason)

    quarantined = flagged.where(F.col("reason").isNotNull()).select(
        "event_id", "txn_id", "reason",
        F.coalesce("_corrupt_record", F.to_json(F.struct(*[c for c in raw.columns if c != "_corrupt_record"])))
        .alias("raw_record"),
    )
    valid = flagged.where(F.col("reason").isNull()).drop("reason", "_corrupt_record", "_ccy_ok")
    return valid, quarantined


def dedupe(valid: DataFrame) -> DataFrame:
    """Keep one row per event_id (webhook retries resend identical events)."""
    w = Window.partitionBy("event_id").orderBy(F.col("event_ts_parsed").asc())
    return valid.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def to_silver(events: DataFrame, fx: DataFrame, ingest_date: str) -> DataFrame:
    rates = fx.select("currency", F.col("rate_to_usd").cast(T.DecimalType(18, 6)).alias("rate_to_usd"))
    return (
        events.join(F.broadcast(rates), on="currency", how="inner")
        .select(
            "event_id", "txn_id", "merchant_id", "event_type",
            F.col("amount_dec").alias("amount"),
            "currency",
            F.round(F.col("amount_dec") * F.col("rate_to_usd"), 2).cast(T.DecimalType(18, 2)).alias("amount_usd"),
            "card_country",
            F.col("event_ts_parsed").alias("event_ts"),
            F.lit(ingest_date).cast("date").alias("ingest_date"),
        )
    )


def run(data_dir: str, ingest_date: str, spark: SparkSession | None = None) -> RunMetrics:
    spark = spark or build_spark()
    base = Path(data_dir)

    raw = read_raw(spark, str(base / "landing" / f"event_date={ingest_date}"))
    fx = spark.read.option("header", True).csv(str(base / "reference" / "fx_rates" / f"{ingest_date}.csv"))

    valid, quarantined = validate(raw, fx)
    deduped = dedupe(valid)
    silver = to_silver(deduped, fx, ingest_date)

    silver.write.mode("overwrite").partitionBy("ingest_date").parquet(str(base / "silver" / "payment_events"))
    (quarantined.withColumn("ingest_date", F.lit(ingest_date).cast("date"))
     .write.mode("overwrite").partitionBy("ingest_date").parquet(str(base / "silver" / "quarantine")))

    raw_rows = raw.count()
    valid_rows = valid.count()
    silver_rows = spark.read.parquet(str(base / "silver" / "payment_events")) \
        .where(F.col("ingest_date") == ingest_date).count()
    metrics = RunMetrics(
        ingest_date=ingest_date,
        raw_rows=raw_rows,
        valid_rows=silver_rows,
        duplicates_removed=valid_rows - silver_rows,
        quarantined_rows=raw_rows - valid_rows,
    )

    metrics_path = base / "metrics" / f"{ingest_date}.json"
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    metrics_path.write_text(json.dumps({**asdict(metrics), "quarantine_rate": metrics.quarantine_rate}, indent=2))
    raw.unpersist()
    return metrics


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data", default="data")
    p.add_argument("--date", required=True)
    p.add_argument("--max-quarantine-rate", type=float, default=0.05,
                   help="Fail the run if more than this share of rows is quarantined")
    args = p.parse_args()

    metrics = run(args.data, args.date)
    print(json.dumps(asdict(metrics)))
    if metrics.quarantine_rate > args.max_quarantine_rate:
        raise SystemExit(f"quarantine rate {metrics.quarantine_rate:.2%} exceeds "
                         f"{args.max_quarantine_rate:.2%}; refusing to publish {args.date}")


if __name__ == "__main__":
    main()
