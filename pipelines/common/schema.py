"""Explicit PySpark schema for the source BTC transactions Parquet data.

The source encodes monetary columns as doubles; Silver/Gold should convert
them to decimal types. Source timestamps have nanosecond Arrow types without
timezone metadata, while Spark TimestampType has microsecond precision.
Consumers should interpret them using the repository's UTC convention.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


OUTPUT_SCHEMA = StructType(
    [
        StructField("address", StringType(), nullable=True),
        StructField("index", LongType(), nullable=True),
        StructField("required_signatures", LongType(), nullable=True),
        StructField("script_asm", StringType(), nullable=True),
        StructField("script_hex", StringType(), nullable=True),
        StructField("type", StringType(), nullable=True),
        StructField("value", DoubleType(), nullable=True),
    ]
)

INPUT_SCHEMA = StructType(
    [
        StructField("address", StringType(), nullable=True),
        StructField("index", LongType(), nullable=True),
        StructField("required_signatures", LongType(), nullable=True),
        StructField("script_asm", StringType(), nullable=True),
        StructField("script_hex", StringType(), nullable=True),
        StructField("sequence", LongType(), nullable=True),
        StructField("spent_output_index", LongType(), nullable=True),
        StructField("spent_transaction_hash", StringType(), nullable=True),
        StructField(
            "txinwitness",
            ArrayType(StringType(), containsNull=True),
            nullable=True,
        ),
        StructField("type", StringType(), nullable=True),
        StructField("value", DoubleType(), nullable=True),
    ]
)

TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("txid", StringType(), nullable=True),
        StructField("hash", StringType(), nullable=True),
        StructField("version", LongType(), nullable=True),
        StructField("size", LongType(), nullable=True),
        StructField("block_hash", StringType(), nullable=True),
        StructField("block_number", LongType(), nullable=True),
        StructField("index", LongType(), nullable=True),
        StructField("virtual_size", LongType(), nullable=True),
        StructField("lock_time", LongType(), nullable=True),
        StructField("input_count", LongType(), nullable=True),
        StructField("output_count", LongType(), nullable=True),
        StructField("is_coinbase", BooleanType(), nullable=True),
        StructField("output_value", DoubleType(), nullable=True),
        StructField(
            "outputs",
            ArrayType(OUTPUT_SCHEMA, containsNull=True),
            nullable=True,
        ),
        StructField("block_timestamp", TimestampType(), nullable=True),
        StructField("date", StringType(), nullable=True),
        StructField("last_modified", TimestampType(), nullable=True),
        StructField("fee", DoubleType(), nullable=True),
        StructField("input_value", DoubleType(), nullable=True),
        StructField(
            "inputs",
            ArrayType(INPUT_SCHEMA, containsNull=True),
            nullable=True,
        ),
    ]
)


BRONZE_METADATA_FIELDS = (
    StructField("source_file", StringType(), nullable=True),
    StructField("ingested_at", TimestampType(), nullable=True),
)

SILVER_TRANSACTION_COLUMNS = tuple(
    field.name for field in (*TRANSACTIONS_SCHEMA.fields, *BRONZE_METADATA_FIELDS)
)
