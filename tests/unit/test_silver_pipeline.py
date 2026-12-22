import os
import sys
from datetime import date, datetime
from decimal import Decimal
from unittest.mock import patch

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipelines.common.dq_rules import (
    check_block_timestamp_not_null,
    check_input_output_counts_match,
    check_non_coinbase_fee_nonnegative,
    check_txid_not_null_or_empty,
    check_unique_txid_index,
    check_unique_txid_per_date,
)
from pipelines.common.schema import TRANSACTIONS_SCHEMA
from pipelines.silver.build_silver import transform_bronze_partition


@pytest.fixture(scope="module")
def spark():
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("test-silver-pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .config("spark.sql.parquet.columnarReaderBatchSize", "128")
    )
    with patch.dict(os.environ):
        os.environ.pop("SPARK_HOME", None)
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_dq_rules_report_failures_and_severity(spark):
    schema = StructType(
        [
            StructField("txid", StringType(), True),
            StructField("date", DateType(), True),
            StructField("block_timestamp", TimestampType(), True),
            StructField("fee", DoubleType(), True),
            StructField("is_coinbase", BooleanType(), True),
            StructField("input_count", IntegerType(), True),
            StructField("inputs", ArrayType(StringType()), True),
            StructField("output_count", IntegerType(), True),
            StructField("outputs", ArrayType(StringType()), True),
        ]
    )
    process_date = date(2026, 12, 19)
    rows = [
        (
            "valid",
            process_date,
            datetime(2026, 12, 19, 12),
            0.01,
            False,
            1,
            ["input"],
            1,
            ["output"],
        ),
        (
            "",
            process_date,
            None,
            -0.01,
            False,
            2,
            ["input"],
            2,
            ["output"],
        ),
        (
            "duplicate",
            process_date,
            datetime(2026, 12, 19, 12),
            0.01,
            False,
            1,
            ["input"],
            1,
            ["output"],
        ),
        (
            "duplicate",
            process_date,
            datetime(2026, 12, 19, 12),
            0.01,
            False,
            1,
            ["input"],
            1,
            ["output"],
        ),
    ]
    dataframe = spark.createDataFrame(rows, schema)

    txid_result = check_txid_not_null_or_empty(dataframe)
    timestamp_result = check_block_timestamp_not_null(dataframe)
    fee_result = check_non_coinbase_fee_nonnegative(dataframe)
    count_result = check_input_output_counts_match(dataframe)
    duplicate_result = check_unique_txid_per_date(dataframe)

    assert (txid_result.failed_rows, txid_result.total_rows) == (1, 4)
    assert (timestamp_result.failed_rows, timestamp_result.total_rows) == (1, 4)
    assert (fee_result.failed_rows, fee_result.total_rows) == (1, 4)
    assert (count_result.failed_rows, count_result.total_rows) == (1, 4)
    assert (duplicate_result.failed_rows, duplicate_result.total_rows) == (2, 4)
    assert not txid_result.passed and txid_result.severity == "error"

    warn_result = check_txid_not_null_or_empty(
        dataframe,
        severity="warn",
        threshold=1,
    )
    assert warn_result.passed
    assert warn_result.severity == "warn"
    assert warn_result.threshold == 1


def test_child_grain_dq_detects_duplicate_txid_index(spark):
    schema = StructType(
        [
            StructField("date", DateType(), False),
            StructField("txid", StringType(), False),
            StructField("index", IntegerType(), True),
        ]
    )
    dataframe = spark.createDataFrame(
        [
            (date(2026, 12, 19), "tx-1", 0),
            (date(2026, 12, 19), "tx-1", 0),
            (date(2026, 12, 19), "tx-1", 1),
        ],
        schema,
    )

    result = check_unique_txid_index(dataframe, "silver.tx_inputs")

    assert result.failed_rows == 2
    assert result.total_rows == 3
    assert not result.passed


def test_transform_sample_data_preserves_rows_and_child_grains(spark):
    sample_path = (
        "sample_data/transactions/date=2026-12-19/"
        "part-00000-80e33b13-c50e-4a52-bc50-a92b570300f8-c000.snappy.parquet"
    )
    source = (
        spark.read.schema(TRANSACTIONS_SCHEMA)
        .parquet(sample_path)
        .limit(12)
        .withColumn("source_file", F.lit(sample_path))
        .withColumn("ingested_at", F.current_timestamp())
    )
    frames = transform_bronze_partition(source, date(2026, 12, 19))

    assert frames.rows_in == frames.rows_out + frames.rows_quarantined
    assert frames.transactions.count() == frames.rows_out
    assert frames.quarantine.count() == frames.rows_quarantined
    assert (
        frames.transactions.groupBy("date", "txid")
        .count()
        .where(F.col("count") > 1)
        .count()
        == 0
    )
    assert (
        frames.tx_inputs.groupBy("date", "txid", "index")
        .count()
        .where(F.col("count") > 1)
        .count()
        == 0
    )
    assert (
        frames.tx_outputs.groupBy("date", "txid", "index")
        .count()
        .where(F.col("count") > 1)
        .count()
        == 0
    )
    assert frames.transactions.schema["date"].dataType == DateType()
    assert frames.transactions.schema["fee"].dataType.simpleString() == "decimal(20,8)"
    assert frames.transactions.schema["input_value"].dataType.simpleString() == "decimal(20,8)"
    assert frames.transactions.schema["output_value"].dataType.simpleString() == "decimal(20,8)"

    input_total = frames.transactions.agg(
        F.sum(F.size("inputs")).alias("total")
    ).first()["total"]
    output_total = frames.transactions.agg(
        F.sum(F.size("outputs")).alias("total")
    ).first()["total"]
    assert input_total == frames.tx_inputs.count()
    assert output_total == frames.tx_outputs.count()

    nested_input_fields = {
        field.name for field in frames.transactions.schema["inputs"].dataType.elementType
    }
    nested_output_fields = {
        field.name for field in frames.transactions.schema["outputs"].dataType.elementType
    }
    assert not {"script_hex", "script_asm", "txinwitness"} & nested_input_fields
    assert not {"script_hex", "script_asm"} & nested_output_fields

    if frames.rows_out:
        first = frames.transactions.select("fee").first()["fee"]
        assert isinstance(first, Decimal) or first is None
