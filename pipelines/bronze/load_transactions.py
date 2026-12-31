import argparse
import logging
import os
from datetime import date

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col, current_timestamp, input_file_name, lit

from pipelines.common.io import merge_delta_by_keys
from pipelines.common.schema import TRANSACTIONS_SCHEMA

TABLE_NAME = "bronze.transactions"
SOURCE_PREFIX = "v1.0/btc/transactions"
logger = logging.getLogger(__name__)
BLOCK_PLACEMENT_COLUMNS = frozenset(
    {
        "block_hash",
        "block_number",
        "index",
        "block_timestamp",
        "last_modified",
        "source_file",
        "ingested_at",
    }
)


def deduplicate_identical_transactions(
    transactions: DataFrame,
) -> tuple[DataFrame, int]:
    """Collapse identical transaction payloads across block placements.

    Keep the most recently modified placement. If timestamps tie, use stable
    placement and source-file fields as tie-breakers. Different transaction
    payloads for the same (date, txid) remain separate for MERGE to reject.
    """
    business_columns = [
        name
        for name in transactions.columns
        if name not in BLOCK_PLACEMENT_COLUMNS
    ]
    keyed = transactions.where(col("txid").isNotNull())
    invalid_keys = transactions.where(col("txid").isNull())
    fingerprinted = keyed.withColumn(
        "_transaction_fingerprint",
        F.sha2(F.to_json(F.struct(*[col(name) for name in business_columns])), 256),
    )
    tie_break_columns = [
        col(name).desc_nulls_last()
        if name == "block_number"
        else col(name).asc_nulls_last()
        for name in (
            "block_number",
            "block_hash",
            "index",
            "block_timestamp",
            "source_file",
        )
        if name in transactions.columns
    ]
    group_window = Window.partitionBy("date", "txid", "_transaction_fingerprint")
    rank_window = group_window.orderBy(
        col("last_modified").desc_nulls_last(),
        *tie_break_columns,
    )
    ranked = fingerprinted.withColumn(
        "_group_size", F.count(F.lit(1)).over(group_window)
    ).withColumn("_duplicate_rank", F.row_number().over(rank_window))
    duplicate_details = (
        ranked.where(col("_group_size") > 1)
        .groupBy("date", "txid", "_transaction_fingerprint")
        .agg(
            F.count(F.lit(1)).alias("copies"),
            F.sort_array(F.collect_list(col("block_number"))).alias(
                "block_numbers"
            ),
        )
        .orderBy("date", "txid")
        .limit(20)
        .collect()
    )
    for duplicate in duplicate_details:
        logger.warning(
            "identical_transaction_placement_collapsed date=%s txid=%s "
            "block_numbers=%s copies=%d",
            duplicate["date"],
            duplicate["txid"],
            duplicate["block_numbers"],
            duplicate["copies"],
        )
    canonical = (
        ranked
        .where(col("_duplicate_rank") == 1)
        .drop("_transaction_fingerprint", "_group_size", "_duplicate_rank")
    )
    rows_removed = keyed.count() - canonical.count()
    result = canonical.unionByName(invalid_keys)
    return result, rows_removed


def load_transactions(
    spark: SparkSession,
    partition_date: date,
    source_path: str,
    delta_path: str,
) -> DataFrame:
    """Load one source partition and merge it into bronze.transactions."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    date_str = partition_date.isoformat()

    raw_df = spark.read.schema(TRANSACTIONS_SCHEMA).parquet(source_path)
    source_file_col = (
        col("_metadata.file_path")
        if os.getenv("DATABRICKS_RUNTIME_VERSION")
        else input_file_name()
    )
    transactions = (
        raw_df.withColumn("date", lit(date_str))
        .withColumn("source_file", source_file_col)
        .withColumn("ingested_at", current_timestamp())
    )

    if not transactions.limit(1).count():
        raise ValueError(
            f"No transactions found for partition date {date_str}"
        )

    transactions, duplicate_rows_removed = deduplicate_identical_transactions(
        transactions
    )
    if duplicate_rows_removed:
        logger.warning(
            "identical_source_duplicates_collapsed date=%s rows_removed=%d",
            date_str,
            duplicate_rows_removed,
        )

    spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
    merge_delta_by_keys(
        spark,
        transactions,
        delta_path,
        match_columns=("date", "txid"),
        partition_columns=("date",),
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {TABLE_NAME} "
        f"USING DELTA LOCATION '{delta_path}'"
    )

    return spark.table(TABLE_NAME).where(f"date = '{date_str}'")



def _bucket_name(value: str) -> str:
    value = value.strip()
    if value.startswith(("s3://", "s3a://")):
        value = value.split("://", 1)[1]
    value = value.rstrip("/")
    if not value or "/" in value:
        raise ValueError("S3_BUCKET must be a bucket name or an s3://bucket URI")
    return value

def _build_spark_session(region: str) -> SparkSession:
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        return spark

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("load-bronze-transactions")
        .master("local[2]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .config("spark.sql.parquet.columnarReaderBatchSize", "512")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
    )


    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if access_key and secret_key:
        builder = builder.config(
            "spark.hadoop.fs.s3a.access.key", access_key
        ).config("spark.hadoop.fs.s3a.secret.key", secret_key)

    extra_packages = [
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    ]
    return configure_spark_with_delta_pip(
        builder, extra_packages=extra_packages
    ).getOrCreate()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Load one S3 transaction date partition into bronze.transactions"
    )
    parser.add_argument(
        "--date",
        required=True,
        type=date.fromisoformat,
        help="Partition date in YYYY-MM-DD format",
    )
    args = parser.parse_args(argv)

    load_dotenv()
    bucket_value = os.getenv("S3_BUCKET", "").strip()
    region = os.getenv("AWS_REGION", "").strip()
    if not bucket_value:
        parser.error("S3_BUCKET is required in .env")
    if not region:
        parser.error("AWS_REGION is required in .env")
    bucket = _bucket_name(bucket_value)

    source_path = (
        f"s3a://{bucket}/{SOURCE_PREFIX}/date={args.date.isoformat()}/"
    )
    delta_path = f"s3a://{bucket}/bronze/transactions"
    spark = _build_spark_session(region)
    try:
        load_transactions(
            spark,
            args.date,
            source_path,
            delta_path,
        )
        print(f"Replaced {TABLE_NAME} partition for {args.date}")
    finally:
        if not os.getenv("DATABRICKS_RUNTIME_VERSION"):
            spark.stop()
    return 0


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise SystemExit(exit_code)

