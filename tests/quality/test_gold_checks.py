import os
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from pipelines.common.schema import TRANSACTIONS_SCHEMA
from pipelines.gold.build_gold import build_gold_frames
from pipelines.quality.gold_quality_checks import (
    DEFAULT_MAX_FEE_RATE,
    DEFAULT_DEVIATION_THRESHOLD_PERCENT,
    FEE_RATE_BY_SCRIPT_TYPE_TABLE,
    FACT_TRANSACTIONS_TABLE,
    GOLD_TABLE_KEYS,
    METRICS_DAILY_TABLE,
    METRICS_HOURLY_TABLE,
    check_daily_completeness,
    check_day_over_day_deviation,
    check_fee_rate_ranges,
    check_freshness,
    check_gold_silver_reconciliation,
    check_hourly_completeness,
    check_non_negative_fees,
    check_not_null_grain_keys,
    check_unique_grain_keys,
    _apply_severity_policy,
    write_quality_results,
)


PROCESS_DATE = date(2026, 12, 19)
SAMPLE_PATH = (
    Path(__file__).resolve().parents[2]
    / "sample_data"
    / "transactions"
    / "date=2026-12-19"
    / "part-00000-80e33b13-c50e-4a52-bc50-a92b570300f8-c000.snappy.parquet"
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("gold-quality-warehouse").as_uri()
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("test-gold-quality-checks")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    with patch.dict(os.environ):
        os.environ.pop("SPARK_HOME", None)
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def sample_gold(spark):
    source = spark.read.schema(TRANSACTIONS_SCHEMA).parquet(str(SAMPLE_PATH))
    silver_transactions = (
        source.withColumn("date", F.to_date("date"))
        .withColumn("fee", F.col("fee").cast(DecimalType(20, 8)))
        .select(
            "date",
            "txid",
            "is_coinbase",
            "fee",
        )
    )
    tx_outputs = (
        source.select(
            F.to_date("date").alias("date"),
            "txid",
            F.explode("outputs").alias("_output"),
        )
        .select(
            "date",
            "txid",
            F.col("_output.index").alias("index"),
            F.col("_output.type").alias("type"),
        )
    )
    frames = build_gold_frames(source, tx_outputs, PROCESS_DATE)
    return silver_transactions, frames


def _fee_rate_tables(frames):
    return {
        FACT_TRANSACTIONS_TABLE: frames.fact_transactions,
        METRICS_DAILY_TABLE: frames.metrics_daily,
        METRICS_HOURLY_TABLE: frames.metrics_hourly,
        FEE_RATE_BY_SCRIPT_TYPE_TABLE: frames.fee_rate_by_script_type,
    }


def test_key_checks_detect_null_and_duplicate_grain_keys(spark, sample_gold):
    _, frames = sample_gold
    for table, keys in GOLD_TABLE_KEYS.items():
        dataframe = getattr(
            frames,
            {
                "gold.fact_transactions": "fact_transactions",
                "gold.dim_date": "dim_date",
                "gold.metrics_daily": "metrics_daily",
                "gold.metrics_hourly": "metrics_hourly",
                "gold.fee_rate_by_script_type": "fee_rate_by_script_type",
            }[table],
        )
        first = dataframe.limit(1)
        duplicated = dataframe.unionByName(first)
        assert not check_unique_grain_keys(
            duplicated, table, keys
        )["passed"]

        null_key = first
        for key in keys:
            null_key = null_key.withColumn(
                key,
                F.lit(None).cast(dataframe.schema[key].dataType),
            )
        assert not check_not_null_grain_keys(
            null_key, table, keys
        )["passed"]


def test_reconciliation_detects_fee_and_count_mismatches(sample_gold):
    silver_transactions, frames = sample_gold
    wrong_fee = silver_transactions.withColumn(
        "fee",
        F.when(
            F.col("is_coinbase") == F.lit(False),
            F.col("fee") + F.lit(Decimal("0.00000001")),
        ).otherwise(F.col("fee")),
    )
    fee_results = check_gold_silver_reconciliation(
        wrong_fee,
        frames.fact_transactions,
    )
    assert fee_results[0]["passed"]
    assert not fee_results[1]["passed"]

    fewer_silver_rows = silver_transactions.limit(1)
    count_results = check_gold_silver_reconciliation(
        fewer_silver_rows,
        frames.fact_transactions,
    )
    assert not count_results[0]["passed"]


def test_value_sanity_checks_detect_negative_fees_and_extreme_rates(sample_gold):
    _, frames = sample_gold
    negative_fee = frames.fact_transactions.withColumn(
        "fee",
        F.when(
            F.col("is_coinbase") == F.lit(False),
            F.lit(Decimal("-0.00000001")),
        ).otherwise(F.col("fee")),
    )
    assert not check_non_negative_fees(negative_fee)["passed"]

    extreme_rates = {
        table: dataframe
        for table, dataframe in _fee_rate_tables(frames).items()
    }
    extreme_rates[FACT_TRANSACTIONS_TABLE] = frames.fact_transactions.withColumn(
        "fee_rate",
        F.when(
            F.col("is_coinbase") == F.lit(False),
            F.lit(Decimal("0.00002")),
        ).otherwise(F.col("fee_rate")),
    )
    results = check_fee_rate_ranges(extreme_rates, DEFAULT_MAX_FEE_RATE)
    fact_result = next(
        result
        for result in results
        if result["table"] == FACT_TRANSACTIONS_TABLE
    )
    assert not fact_result["passed"]


def test_completeness_checks_detect_missing_date_and_hour(sample_gold):
    _, frames = sample_gold
    next_date = date(2026, 12, 20)
    assert not check_daily_completeness(
        frames.metrics_daily,
        PROCESS_DATE,
        next_date,
    )["passed"]
    assert not check_hourly_completeness(
        frames.metrics_hourly.limit(1),
        PROCESS_DATE,
        PROCESS_DATE,
    )["passed"]


def test_freshness_check_detects_gold_behind_run_end(sample_gold):
    _, frames = sample_gold
    assert not check_freshness(
        frames.fact_transactions,
        date(2026, 12, 20),
    )["passed"]


def test_day_over_day_checks_detect_large_fee_and_count_changes(
    sample_gold,
):
    _, frames = sample_gold
    current_date = date(2026, 12, 20)
    previous = frames.fact_transactions
    current = (
        frames.fact_transactions.withColumn("date", F.lit(current_date))
        .withColumn("fee", F.col("fee") * F.lit(Decimal(10)))
    )
    both_days = previous.unionByName(current)
    results = check_day_over_day_deviation(
        both_days,
        current_date,
        current_date,
        DEFAULT_DEVIATION_THRESHOLD_PERCENT,
    )
    fee_result = next(
        result
        for result in results
        if result["name"] == "day_over_day_non_coinbase_total_fee"
    )
    assert not fee_result["passed"]
    assert all(result["severity"] == "warn" for result in results)

    fewer_transactions = (
        previous.unionByName(current.limit(1))
    )
    count_results = check_day_over_day_deviation(
        fewer_transactions,
        current_date,
        current_date,
        DEFAULT_DEVIATION_THRESHOLD_PERCENT,
    )
    count_result = next(
        result
        for result in count_results
        if result["name"] == "day_over_day_non_coinbase_transaction_count"
    )
    assert not count_result["passed"]


def test_results_are_persisted_idempotently_and_severity_policy(
    spark,
    caplog,
):
    run_id = str(uuid4())
    spark.sql("CREATE SCHEMA IF NOT EXISTS ops")
    spark.sql(
        "CREATE TABLE IF NOT EXISTS ops.quality_results ("
        "run_id STRING NOT NULL, "
        "task_name STRING NOT NULL, "
        "start_date DATE NOT NULL, "
        "end_date DATE NOT NULL, "
        "name STRING NOT NULL, "
        "table_name STRING NOT NULL, "
        "severity STRING NOT NULL, "
        "passed BOOLEAN NOT NULL, "
        "observed STRING NOT NULL, "
        "expected STRING NOT NULL, "
        "recorded_at TIMESTAMP NOT NULL"
        ") USING DELTA"
    )
    results = [
        {
            "name": "example_error",
            "table": FACT_TRANSACTIONS_TABLE,
            "severity": "error",
            "passed": False,
            "observed": {"actual": 1},
            "expected": {"actual": 0},
        }
    ]
    write_quality_results(spark, run_id, PROCESS_DATE, PROCESS_DATE, results)
    write_quality_results(spark, run_id, PROCESS_DATE, PROCESS_DATE, results)
    assert (
        spark.table("ops.quality_results")
        .where(F.col("run_id") == run_id)
        .count()
        == 1
    )

    warn_result = dict(results[0], severity="warn")
    _apply_severity_policy([warn_result])
    assert "Gold quality check failed" in caplog.text

    with pytest.raises(RuntimeError, match="Gold quality error checks failed"):
        _apply_severity_policy(results)
