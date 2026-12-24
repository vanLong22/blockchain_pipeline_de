import argparse
import os
import time
import uuid
from datetime import date
from typing import NamedTuple, Optional

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType
from pyspark.sql.window import Window

from ops.record_run import record_run, require_ops_tables
from pipelines.common.schema import SILVER_TRANSACTION_COLUMNS


BRONZE_TABLE = "bronze.transactions"
SILVER_TRANSACTIONS_TABLE = "silver.transactions"
SILVER_INPUTS_TABLE = "silver.tx_inputs"
SILVER_OUTPUTS_TABLE = "silver.tx_outputs"
SILVER_QUARANTINE_TABLE = "silver.quarantine"
MONEY_TYPE = DecimalType(20, 8)
MONEY_COLUMNS = ("fee", "input_value", "output_value")
ALLOWED_MONEY_INPUT_TYPES = (DoubleType(), MONEY_TYPE)


class SilverFrames(NamedTuple):
    transactions: DataFrame
    tx_inputs: DataFrame
    tx_outputs: DataFrame
    quarantine: DataFrame
    rows_in: int
    rows_out: int
    rows_quarantined: int


def _require_source_columns(dataframe: DataFrame) -> None:
    required = {
        "txid",
        "date",
        "block_timestamp",
        "fee",
        "input_value",
        "output_value",
        "is_coinbase",
        "input_count",
        "inputs",
        "output_count",
        "outputs",
        "source_file",
        "ingested_at",
    }
    missing = sorted(required - set(dataframe.columns))
    if missing:
        raise ValueError(f"bronze.transactions is missing columns: {missing}")

    unexpected = sorted(set(dataframe.columns) - set(SILVER_TRANSACTION_COLUMNS))
    if unexpected:
        raise ValueError(
            f"bronze.transactions contains unexpected columns: {unexpected}"
        )

    for column_name in MONEY_COLUMNS:
        actual_type = dataframe.schema[column_name].dataType
        if actual_type not in ALLOWED_MONEY_INPUT_TYPES:
            allowed = ", ".join(t.simpleString() for t in ALLOWED_MONEY_INPUT_TYPES)
            raise ValueError(
                f"bronze.transactions column '{column_name}' has type "
                f"'{actual_type.simpleString()}'; expected one of: {allowed}"
            )


def _input_array_without_heavy_fields():
    return F.transform(
        F.col("inputs"),
        lambda item: item.dropFields(
            "script_hex",
            "script_asm",
            "txinwitness",
        ).withField("value", item["value"].cast(MONEY_TYPE)),
    )


def _output_array_without_heavy_fields():
    return F.transform(
        F.col("outputs"),
        lambda item: item.dropFields(
            "script_hex",
            "script_asm",
        ).withField("value", item["value"].cast(MONEY_TYPE)),
    )


def transform_bronze_partition(
    bronze_transactions: DataFrame,
    process_date: date,
) -> SilverFrames:
    _require_source_columns(bronze_transactions)
    date_string = process_date.isoformat()
    source = bronze_transactions.where(
        F.to_date(F.col("date")) == F.lit(date_string).cast("date")
    ).withColumn("date", F.to_date(F.col("date")))
    rows_in = source.count()
    if rows_in == 0:
        raise ValueError(f"No bronze transactions found for {date_string}")

    reasons = F.concat_ws(
        "; ",
        F.when(
            F.col("txid").isNull() | (F.col("txid") == ""),
            F.lit("txid is null or empty"),
        ),
        F.when(
            F.col("block_timestamp").isNull(),
            F.lit("block_timestamp is null"),
        ),
        F.when(
            (F.col("is_coinbase") == F.lit(False))
            & (F.col("fee") < F.lit(0)),
            F.lit("fee is negative for non-coinbase transaction"),
        ),
        F.when(
            F.col("input_count").isNull()
            | F.col("inputs").isNull()
            | (F.col("input_count") != F.size(F.col("inputs"))),
            F.lit("input_count does not equal size(inputs)"),
        ),
        F.when(
            F.col("output_count").isNull()
            | F.col("outputs").isNull()
            | (F.col("output_count") != F.size(F.col("outputs"))),
            F.lit("output_count does not equal size(outputs)"),
        ),
    )
    annotated = source.withColumn("_base_reason", reasons)
    valid_candidate = F.col("_base_reason") == ""
    order_columns = [
        F.col(name).asc_nulls_last()
        for name in ("source_file", "last_modified", "block_number", "index", "hash")
        if name in annotated.columns
    ]
    if not order_columns:
        order_columns = [F.lit(1)]
    duplicate_window = Window.partitionBy("date", "txid").orderBy(
        valid_candidate.desc(),
        *order_columns,
    )
    annotated = (
        annotated.withColumn("_duplicate_rank", F.row_number().over(duplicate_window))
        .withColumn(
            "_duplicate_reason",
            F.when(
                (F.col("txid").isNotNull())
                & (F.col("txid") != "")
                & (F.col("_duplicate_rank") > 1),
                F.lit("duplicate txid within a date"),
            ),
        )
        .withColumn(
            "_reason",
            F.concat_ws("; ", F.col("_base_reason"), F.col("_duplicate_reason")),
        )
    )

    quarantine = (
        annotated.where(F.col("_reason") != "")
        .select(
            F.col("txid"),
            F.col("date"),
            F.lit(BRONZE_TABLE).alias("source_table"),
            F.col("_reason").alias("reason"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    valid = annotated.where(F.col("_reason") == "").drop(
        "_base_reason",
        "_duplicate_rank",
        "_duplicate_reason",
        "_reason",
    )
    valid = (
        valid.withColumn("date", F.to_date(F.col("date")))
        .withColumn("fee", F.col("fee").cast(MONEY_TYPE))
        .withColumn("input_value", F.col("input_value").cast(MONEY_TYPE))
        .withColumn("output_value", F.col("output_value").cast(MONEY_TYPE))
        .withColumn("inputs", _input_array_without_heavy_fields())
        .withColumn("outputs", _output_array_without_heavy_fields())
    )

    transactions = valid.select(*SILVER_TRANSACTION_COLUMNS)
    tx_inputs = (
        valid.select(
            "txid",
            "date",
            "source_file",
            "ingested_at",
            F.explode("inputs").alias("_input"),
        )
        .select(
            "txid",
            "date",
            "source_file",
            "ingested_at",
            F.col("_input.*"),
        )
    )
    tx_outputs = (
        valid.select(
            "txid",
            "date",
            "source_file",
            "ingested_at",
            F.explode("outputs").alias("_output"),
        )
        .select(
            "txid",
            "date",
            "source_file",
            "ingested_at",
            F.col("_output.*"),
        )
    )

    rows_out = transactions.count()
    rows_quarantined = quarantine.count()
    if rows_in != rows_out + rows_quarantined:
        raise RuntimeError(
            "Transaction row conservation failed: "
            f"rows_in={rows_in}, rows_out={rows_out}, "
            f"rows_quarantined={rows_quarantined}"
        )
    return SilverFrames(
        transactions=transactions,
        tx_inputs=tx_inputs,
        tx_outputs=tx_outputs,
        quarantine=quarantine,
        rows_in=rows_in,
        rows_out=rows_out,
        rows_quarantined=rows_quarantined,
    )


def replace_date_partition(
    spark: SparkSession,
    dataframe: DataFrame,
    table_name: str,
    delta_path: str,
    process_date: date,
) -> None:
    date_string = process_date.isoformat()
    database_name = table_name.split(".", maxsplit=1)[0]
    if database_name != "silver":
        raise ValueError(f"Silver table expected, got {table_name}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {database_name}")
    (
        dataframe.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"date = '{date_string}'")
        .partitionBy("date")
        .save(delta_path)
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table_name} "
        f"USING DELTA LOCATION '{delta_path}'"
    )


def build_silver_for_date(
    spark: SparkSession,
    process_date: date,
    bucket: str,
) -> dict:
    require_ops_tables(spark)
    run_id = str(uuid.uuid4())
    started_at = time.monotonic()
    rows_in = 0
    rows_out = 0
    rows_quarantined = 0
    file_count = 0
    status = "failed"
    try:
        frames = transform_bronze_partition(
            spark.table(BRONZE_TABLE),
            process_date,
        )
        rows_in = frames.rows_in
        rows_out = frames.rows_out
        rows_quarantined = frames.rows_quarantined
        file_count = frames.transactions.select("source_file").distinct().count()

        outputs = (
            (
                SILVER_TRANSACTIONS_TABLE,
                frames.transactions,
                f"s3a://{bucket}/silver/transactions",
            ),
            (
                SILVER_INPUTS_TABLE,
                frames.tx_inputs,
                f"s3a://{bucket}/silver/tx_inputs",
            ),
            (
                SILVER_OUTPUTS_TABLE,
                frames.tx_outputs,
                f"s3a://{bucket}/silver/tx_outputs",
            ),
            (
                SILVER_QUARANTINE_TABLE,
                frames.quarantine,
                f"s3a://{bucket}/silver/quarantine",
            ),
        )
        for table_name, dataframe, delta_path in outputs:
            replace_date_partition(
                spark,
                dataframe,
                table_name,
                delta_path,
                process_date,
            )
        status = "success"
        return {
            "run_id": run_id,
            "rows_in": rows_in,
            "rows_out": rows_out,
            "rows_quarantined": rows_quarantined,
            "status": status,
        }
    finally:
        record_run(
            spark=spark,
            run_id=run_id,
            task_name="silver_build",
            process_date=process_date,
            rows_in=rows_in,
            rows_out=rows_out,
            rows_quarantined=rows_quarantined,
            duration_seconds=time.monotonic() - started_at,
            status=status,
            file_count=file_count,
        )


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build Silver transaction tables for one process date"
    )
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    args = parser.parse_args(argv)

    load_dotenv()
    bucket = os.getenv("S3_BUCKET", "").strip()
    region = os.getenv("AWS_REGION", "").strip()
    if not bucket:
        parser.error("S3_BUCKET is required")
    if not region:
        parser.error("AWS_REGION is required")
    bucket = bucket.removeprefix("s3://").removeprefix("s3a://").rstrip("/")
    if "/" in bucket:
        parser.error("S3_BUCKET must contain only the bucket name")

    from pipelines.bronze.load_transactions import _build_spark_session

    spark = _build_spark_session(region)
    try:
        result = build_silver_for_date(spark, args.date, bucket)
        print(result)
    finally:
        if not os.getenv("DATABRICKS_RUNTIME_VERSION"):
            spark.stop()
    return 0


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise SystemExit(exit_code)
