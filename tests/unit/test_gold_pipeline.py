import os
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipelines.gold.build_gold import build_gold_frames
from pipelines.gold.build_gold import replace_gold_date_partition


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("gold-warehouse").as_uri()
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("test-gold-pipeline")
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


def test_gold_aggregates_do_not_inflate_transaction_totals(spark):
    process_date = date(2026, 12, 19)
    transaction_schema = StructType(
        [
            StructField("date", DateType(), False),
            StructField("txid", StringType(), False),
            StructField("block_timestamp", TimestampType(), True),
            StructField("fee", DecimalType(20, 8), True),
            StructField("virtual_size", LongType(), True),
            StructField("input_count", LongType(), True),
            StructField("is_coinbase", BooleanType(), True),
        ]
    )
    transactions = spark.createDataFrame(
        [
            (
                process_date,
                "tx-a",
                datetime(2026, 12, 19, 1, 10, tzinfo=timezone.utc),
                Decimal("0.00020000"),
                100,
                2,
                False,
            ),
            (
                process_date,
                "tx-b",
                datetime(2026, 12, 19, 1, 40, tzinfo=timezone.utc),
                Decimal("0.00030000"),
                200,
                1,
                False,
            ),
            (
                process_date,
                "coinbase",
                datetime(2026, 12, 19, 2, 5, tzinfo=timezone.utc),
                None,
                100,
                0,
                True,
            ),
        ],
        transaction_schema,
    )
    output_schema = StructType(
        [
            StructField("date", DateType(), False),
            StructField("txid", StringType(), False),
            StructField("index", IntegerType(), False),
            StructField("type", StringType(), True),
        ]
    )
    tx_outputs = spark.createDataFrame(
        [
            (process_date, "tx-a", 0, "P2WPKH"),
            (process_date, "tx-a", 1, "P2WPKH"),
            (process_date, "tx-a", 2, "P2SH"),
            (process_date, "tx-b", 0, "P2WPKH"),
            (process_date, "coinbase", 0, "P2WPKH"),
        ],
        output_schema,
    )

    frames = build_gold_frames(transactions, tx_outputs, process_date)

    assert frames.fact_transactions.count() == 3
    assert frames.fact_transactions.select("txid").distinct().count() == 3
    daily = frames.metrics_daily.first()
    assert daily.tx_count_daily == 3
    assert daily.coinbase_tx_count == 1
    assert daily.non_coinbase_tx_count == 2
    assert daily.coinbase_share == Decimal("33.3333")
    assert daily.avg_virtual_size == Decimal("133.3333")
    assert daily.avg_input_count == Decimal("1.5000")
    assert daily.fee_metric_tx_count == 2

    hourly = {
        row.hour_utc: row for row in frames.metrics_hourly.collect()
    }
    assert hourly[1].tx_count_hourly == 2
    assert hourly[1].fee_metric_tx_count == 2
    assert hourly[2].tx_count_hourly == 1
    assert hourly[2].fee_metric_tx_count == 0
    assert hourly[2].fee_rate_by_hour is None

    by_script_type = {
        row.script_type: row
        for row in frames.fee_rate_by_script_type.collect()
    }
    assert set(by_script_type) == {"P2WPKH", "P2SH"}
    assert by_script_type["P2WPKH"].fee_metric_tx_count == 2
    assert by_script_type["P2WPKH"].avg_fee_rate_by_script_type == Decimal(
        "0.0000017500000000"
    )
    assert by_script_type["P2SH"].fee_metric_tx_count == 1
    assert by_script_type["P2SH"].avg_fee_rate_by_script_type == Decimal(
        "0.0000020000000000"
    )
    assert sum(
        row.fee_metric_tx_count for row in by_script_type.values()
    ) == 3
    assert tx_outputs.count() == 5


def test_gold_rejects_empty_transaction_date(spark):
    process_date = date(2026, 12, 19)
    transaction_schema = StructType(
        [
            StructField("date", DateType(), False),
            StructField("txid", StringType(), False),
            StructField("block_timestamp", TimestampType(), True),
            StructField("fee", DecimalType(20, 8), True),
            StructField("virtual_size", LongType(), True),
            StructField("input_count", LongType(), True),
            StructField("is_coinbase", BooleanType(), True),
        ]
    )
    transactions = spark.createDataFrame([], transaction_schema)
    output_schema = StructType(
        [
            StructField("date", DateType(), False),
            StructField("txid", StringType(), False),
            StructField("type", StringType(), True),
        ]
    )
    tx_outputs = spark.createDataFrame([], output_schema)

    with pytest.raises(ValueError, match="No Silver transactions found"):
        build_gold_frames(transactions, tx_outputs, process_date)


def test_gold_date_partition_replacement_is_idempotent(spark, tmp_path):
    schema = StructType(
        [
            StructField("date", DateType(), False),
            StructField("txid", StringType(), False),
        ]
    )
    first_date = date(2026, 12, 19)
    second_date = date(2026, 12, 20)
    first_batch = spark.createDataFrame(
        [(first_date, "tx-1"), (first_date, "tx-2")],
        schema,
    )
    second_batch = spark.createDataFrame(
        [(second_date, "tx-3")],
        schema,
    )
    table_name = f"gold.test_gold_{uuid4().hex}"
    delta_path = (tmp_path / "gold-delta").as_uri()

    replace_gold_date_partition(
        spark, first_batch, table_name, delta_path, first_date
    )
    replace_gold_date_partition(
        spark, second_batch, table_name, delta_path, second_date
    )
    replace_gold_date_partition(
        spark, first_batch, table_name, delta_path, first_date
    )

    table = spark.table(table_name)
    assert table.count() == 3
    assert (
        table.where(F.col("date") == first_date).count()
        == first_batch.count()
    )
    assert table.where(F.col("date") == second_date).count() == 1
