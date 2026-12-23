import argparse
import os
from datetime import date
from typing import NamedTuple, Optional

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


SILVER_TRANSACTIONS_TABLE = "silver.transactions"
SILVER_OUTPUTS_TABLE = "silver.tx_outputs"

FACT_TRANSACTIONS_TABLE = "gold.fact_transactions"
DIM_DATE_TABLE = "gold.dim_date"
METRICS_DAILY_TABLE = "gold.metrics_daily"
METRICS_HOURLY_TABLE = "gold.metrics_hourly"
FEE_RATE_BY_SCRIPT_TYPE_TABLE = "gold.fee_rate_by_script_type"

MONEY_TYPE = DecimalType(20, 8)
FEE_RATE_TYPE = DecimalType(28, 16)
AVERAGE_TYPE = DecimalType(20, 4)
PERCENT_TYPE = DecimalType(9, 4)
PERCENTILE_ACCURACY = 10000


class GoldFrames(NamedTuple):
    fact_transactions: DataFrame
    dim_date: DataFrame
    metrics_daily: DataFrame
    metrics_hourly: DataFrame
    fee_rate_by_script_type: DataFrame


def _require_columns(dataframe: DataFrame, required: set[str], table: str) -> None:
    missing = sorted(required - set(dataframe.columns))
    if missing:
        raise ValueError(f"{table} is missing columns: {missing}")


def build_gold_frames(
    silver_transactions: DataFrame,
    silver_tx_outputs: DataFrame,
    process_date: date,
) -> GoldFrames:
    _require_columns(
        silver_transactions,
        {
            "date",
            "txid",
            "block_timestamp",
            "fee",
            "virtual_size",
            "input_count",
            "is_coinbase",
        },
        SILVER_TRANSACTIONS_TABLE,
    )
    _require_columns(
        silver_tx_outputs,
        {"date", "txid", "type"},
        SILVER_OUTPUTS_TABLE,
    )

    silver_transactions.sparkSession.conf.set(
        "spark.sql.session.timeZone", "UTC"
    )
    date_filter = F.lit(process_date.isoformat()).cast("date")
    transaction_source = silver_transactions.where(
        F.to_date(F.col("date")) == date_filter
    )
    if not transaction_source.limit(1).count():
        raise ValueError(
            f"No Silver transactions found for {process_date.isoformat()}"
        )

    fact_transactions = (
        transaction_source.select(
            F.to_date("date").alias("date"),
            F.col("txid").cast("string").alias("txid"),
            F.col("block_timestamp").cast("timestamp").alias("block_timestamp"),
            F.col("fee").cast(MONEY_TYPE).alias("fee"),
            F.col("virtual_size").cast("long").alias("virtual_size"),
            F.col("input_count").cast("long").alias("input_count"),
            F.col("is_coinbase").cast("boolean").alias("is_coinbase"),
        )
        .withColumn(
            "fee_rate",
            F.when(
                (F.col("is_coinbase") == F.lit(False))
                & F.col("fee").isNotNull()
                & (F.col("virtual_size") > 0),
                F.col("fee") / F.col("virtual_size"),
            ).cast(FEE_RATE_TYPE),
        )
    )

    dim_date = fact_transactions.select("date").distinct().select(
        F.col("date").cast("date").alias("date"),
        F.year("date").cast("int").alias("year"),
        F.quarter("date").cast("int").alias("quarter"),
        F.month("date").cast("int").alias("month"),
        F.dayofmonth("date").cast("int").alias("day_of_month"),
        F.dayofweek("date").cast("int").alias("day_of_week_sunday_1"),
    )

    daily_aggregates = fact_transactions.groupBy("date").agg(
        F.count(F.lit(1)).cast("long").alias("tx_count_daily"),
        F.sum(
            F.when(F.col("is_coinbase") == F.lit(True), 1).otherwise(0)
        ).cast("long").alias("coinbase_tx_count"),
        F.sum(
            F.when(F.col("is_coinbase") == F.lit(False), 1).otherwise(0)
        ).cast("long").alias("non_coinbase_tx_count"),
        F.avg("virtual_size").cast(AVERAGE_TYPE).alias("avg_virtual_size"),
        F.avg(
            F.when(
                F.col("is_coinbase") == F.lit(False),
                F.col("input_count"),
            )
        ).cast(AVERAGE_TYPE).alias("avg_input_count"),
        F.count("fee_rate").cast("long").alias("fee_metric_tx_count"),
        F.avg("fee_rate").cast(FEE_RATE_TYPE).alias("avg_fee_rate_daily"),
        F.percentile_approx(
            "fee_rate", 0.25, PERCENTILE_ACCURACY
        ).cast(FEE_RATE_TYPE).alias("p25_fee_rate_daily"),
        F.percentile_approx(
            "fee_rate", 0.50, PERCENTILE_ACCURACY
        ).cast(FEE_RATE_TYPE).alias("median_fee_rate_daily"),
        F.percentile_approx(
            "fee_rate", 0.75, PERCENTILE_ACCURACY
        ).cast(FEE_RATE_TYPE).alias("p75_fee_rate_daily"),
    )
    metrics_daily = daily_aggregates.withColumn(
        "coinbase_share",
        (
            F.col("coinbase_tx_count").cast(PERCENT_TYPE)
            * F.lit(100).cast(PERCENT_TYPE)
            / F.col("tx_count_daily").cast(PERCENT_TYPE)
        ).cast(PERCENT_TYPE),
    )

    metrics_hourly = (
        fact_transactions.withColumn(
            "hour_utc",
            F.hour("block_timestamp").cast("int"),
        )
        .groupBy("date", "hour_utc")
        .agg(
            F.count(F.lit(1)).cast("long").alias("tx_count_hourly"),
            F.count("fee_rate").cast("long").alias("fee_metric_tx_count"),
            F.avg("fee_rate")
            .cast(FEE_RATE_TYPE)
            .alias("fee_rate_by_hour"),
        )
    )

    transaction_type_pairs = (
        silver_tx_outputs.where(F.to_date(F.col("date")) == date_filter)
        .select(
            F.to_date("date").alias("date"),
            F.col("txid").cast("string").alias("txid"),
            F.col("type").cast("string").alias("script_type"),
        )
        .distinct()
    )
    eligible_facts = fact_transactions.where(
        F.col("fee_rate").isNotNull()
    ).select("date", "txid", "fee_rate")
    fee_rate_by_script_type = (
        transaction_type_pairs.join(
            eligible_facts,
            on=["date", "txid"],
            how="inner",
        )
        .groupBy("date", "script_type")
        .agg(
            F.count(F.lit(1)).cast("long").alias("fee_metric_tx_count"),
            F.avg("fee_rate")
            .cast(FEE_RATE_TYPE)
            .alias("avg_fee_rate_by_script_type"),
        )
    )

    return GoldFrames(
        fact_transactions=fact_transactions,
        dim_date=dim_date,
        metrics_daily=metrics_daily,
        metrics_hourly=metrics_hourly,
        fee_rate_by_script_type=fee_rate_by_script_type,
    )


def replace_gold_date_partition(
    spark: SparkSession,
    dataframe: DataFrame,
    table_name: str,
    delta_path: str,
    process_date: date,
) -> None:
    if not table_name.startswith("gold."):
        raise ValueError(f"Gold table expected, got {table_name}")

    date_string = process_date.isoformat()
    spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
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


def build_gold_for_date(
    spark: SparkSession,
    process_date: date,
    bucket: str,
) -> dict[str, int | str]:
    frames = build_gold_frames(
        spark.table(SILVER_TRANSACTIONS_TABLE),
        spark.table(SILVER_OUTPUTS_TABLE),
        process_date,
    )
    outputs = (
        (
            FACT_TRANSACTIONS_TABLE,
            frames.fact_transactions,
            f"s3a://{bucket}/gold/fact_transactions",
        ),
        (
            DIM_DATE_TABLE,
            frames.dim_date,
            f"s3a://{bucket}/gold/dim_date",
        ),
        (
            METRICS_DAILY_TABLE,
            frames.metrics_daily,
            f"s3a://{bucket}/gold/metrics_daily",
        ),
        (
            METRICS_HOURLY_TABLE,
            frames.metrics_hourly,
            f"s3a://{bucket}/gold/metrics_hourly",
        ),
        (
            FEE_RATE_BY_SCRIPT_TYPE_TABLE,
            frames.fee_rate_by_script_type,
            f"s3a://{bucket}/gold/fee_rate_by_script_type",
        ),
    )
    for table_name, dataframe, delta_path in outputs:
        replace_gold_date_partition(
            spark,
            dataframe,
            table_name,
            delta_path,
            process_date,
        )

    return {
        "date": process_date.isoformat(),
        "fact_transactions": frames.fact_transactions.count(),
        "dim_date": frames.dim_date.count(),
        "metrics_daily": frames.metrics_daily.count(),
        "metrics_hourly": frames.metrics_hourly.count(),
        "fee_rate_by_script_type": frames.fee_rate_by_script_type.count(),
    }


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build Gold transaction metrics for one process date"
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
        result = build_gold_for_date(spark, args.date, bucket)
        print(result)
    finally:
        if not os.getenv("DATABRICKS_RUNTIME_VERSION"):
            spark.stop()
    return 0


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise SystemExit(exit_code)
