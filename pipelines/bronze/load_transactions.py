import argparse
import os
from datetime import date
from typing import Optional

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, input_file_name, lit

from pipelines.common.io import merge_delta_by_keys
from pipelines.common.schema import TRANSACTIONS_SCHEMA


TABLE_NAME = "bronze.transactions"
SOURCE_PREFIX = "v1.0/btc/transactions"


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


def main(argv: Optional[list[str]] = None) -> int:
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

