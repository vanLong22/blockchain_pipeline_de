import os
import sys
from datetime import date, datetime
from decimal import Decimal
from unittest.mock import patch

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipelines.common.io import merge_delta_by_keys
from pipelines.common.schema import INPUT_SCHEMA, OUTPUT_SCHEMA, TRANSACTIONS_SCHEMA
from pipelines.silver.build_silver import transform_bronze_partition


PROCESS_DATE = date(2026, 12, 19)
DATE_STRING = PROCESS_DATE.isoformat()
BRONZE_SCHEMA = (
    TRANSACTIONS_SCHEMA.add("source_file", StringType(), nullable=True)
    .add("ingested_at", TimestampType(), nullable=True)
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("failure-injection-warehouse").as_uri()
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("failure-injection-experiments")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.ansi.enabled", "false")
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


def _source_row(txid="tx-1"):
    input_value = {
        field.name: None for field in INPUT_SCHEMA
    }
    input_value.update(
        {
            "address": "input-address",
            "index": 0,
            "required_signatures": 1,
            "sequence": 0,
            "type": "pubkeyhash",
            "value": 0.001,
            "txinwitness": [],
        }
    )
    output_value = {
        field.name: None for field in OUTPUT_SCHEMA
    }
    output_value.update(
        {
            "address": "output-address",
            "index": 0,
            "required_signatures": 1,
            "type": "pubkeyhash",
            "value": 0.0009,
        }
    )
    row = {field.name: None for field in TRANSACTIONS_SCHEMA}
    row.update(
        {
            "txid": txid,
            "hash": f"hash-{txid}",
            "version": 1,
            "size": 200,
            "block_hash": "block-1",
            "block_number": 1,
            "index": 0,
            "virtual_size": 100,
            "lock_time": 0,
            "input_count": 1,
            "output_count": 1,
            "is_coinbase": False,
            "output_value": 0.0009,
            "outputs": [output_value],
            "block_timestamp": datetime(2026, 12, 19, 12, 0),
            "date": DATE_STRING,
            "last_modified": datetime(2026, 12, 19, 12, 1),
            "fee": 0.0001,
            "input_value": 0.001,
            "inputs": [input_value],
        }
    )
    row["source_file"] = "file:///experiment/source.parquet"
    row["ingested_at"] = datetime(2026, 12, 19, 12, 2)
    return row


def _bronze_dataframe(spark, rows=None):
    return spark.createDataFrame(
        rows or [_source_row()],
        BRONZE_SCHEMA,
    )


def test_added_column_passes_through_silver_without_schema_check(spark):
    source = _bronze_dataframe(spark).withColumn(
        "unexpected_column", F.lit("new")
    )

    frames = transform_bronze_partition(source, PROCESS_DATE)

    assert "unexpected_column" in frames.transactions.columns
    assert frames.transactions.first()["unexpected_column"] == "new"


def test_renamed_required_column_is_rejected(spark):
    source = _bronze_dataframe(spark).withColumnRenamed(
        "txid", "transaction_id"
    )

    with pytest.raises(ValueError, match="txid"):
        transform_bronze_partition(source, PROCESS_DATE)


def test_numeric_fee_type_change_is_cast_without_schema_warning(spark):
    source = _bronze_dataframe(spark).withColumn(
        "fee", F.lit("0.00010000")
    )

    frames = transform_bronze_partition(source, PROCESS_DATE)

    assert frames.transactions.schema["fee"].dataType == DecimalType(20, 8)
    assert frames.transactions.first()["fee"] == Decimal("0.00010000")


def test_null_txid_is_quarantined(spark):
    source = _bronze_dataframe(spark).withColumn(
        "txid", F.lit(None).cast("string")
    )

    frames = transform_bronze_partition(source, PROCESS_DATE)

    assert frames.transactions.count() == 0
    assert frames.quarantine.count() == 1
    assert "txid is null or empty" in frames.quarantine.first()["reason"]


def test_duplicate_rows_are_rejected_at_merge_and_quarantined_in_silver(spark, tmp_path):
    rows = [_source_row("duplicate"), _source_row("duplicate")]
    source = _bronze_dataframe(spark, rows)
    merge_source = source.select(
        F.lit(DATE_STRING).alias("date"),
        "txid",
    )

    with pytest.raises(ValueError, match="duplicate MERGE keys"):
        merge_delta_by_keys(
            spark,
            merge_source,
            (tmp_path / "duplicate-delta").as_uri(),
            match_columns=("date", "txid"),
            partition_columns=("date",),
        )

    frames = transform_bronze_partition(source, PROCESS_DATE)
    assert frames.transactions.count() == 1
    assert frames.quarantine.count() == 1
    assert "duplicate txid within a date" in frames.quarantine.first()["reason"]


def test_late_arriving_rows_are_upserted_but_need_downstream_rerun(spark, tmp_path):
    schema = StructType(
        [
            StructField("date", DateType(), nullable=False),
            StructField("txid", StringType(), nullable=False),
            StructField("fee", DecimalType(20, 8), nullable=True),
        ]
    )
    initial = spark.createDataFrame(
        [(PROCESS_DATE, "tx-1", Decimal("0.00010000"))],
        schema,
    )
    late_batch = spark.createDataFrame(
        [
            (PROCESS_DATE, "tx-1", Decimal("0.00020000")),
            (PROCESS_DATE, "tx-2", Decimal("0.00030000")),
        ],
        schema,
    )
    delta_path = (tmp_path / "late-arrival-delta").as_uri()

    merge_delta_by_keys(
        spark, initial, delta_path, ("date", "txid"), ("date",)
    )
    merge_delta_by_keys(
        spark, late_batch, delta_path, ("date", "txid"), ("date",)
    )
    actual = {
        row.txid: row.fee
        for row in spark.read.format("delta").load(delta_path).collect()
    }

    assert actual == {
        "tx-1": Decimal("0.00020000"),
        "tx-2": Decimal("0.00030000"),
    }


def test_many_tiny_files_are_read_without_a_file_count_check(spark, tmp_path):
    parquet_path = tmp_path / "tiny-files"
    (
        spark.range(24)
        .repartition(24)
        .withColumn("date", F.lit(DATE_STRING))
        .write.option("maxRecordsPerFile", 1)
        .mode("overwrite")
        .parquet(str(parquet_path))
    )

    data_files = list(parquet_path.glob("part-*.parquet"))
    actual_rows = spark.read.parquet(str(parquet_path)).count()

    assert len(data_files) == 24
    assert actual_rows == 24
