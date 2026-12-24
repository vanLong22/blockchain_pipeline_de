import argparse
import json
import os
import statistics
import sys
import tempfile
import time
import uuid
from datetime import date
from importlib.metadata import version
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


START_DATE = date(2026, 1, 1)
TARGET_DATE = date(2026, 1, 15)
DATE_COUNT = 30


def _build_spark(warehouse: Path) -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("local-partitioning-benchmark")
        .config("spark.sql.warehouse.dir", warehouse.as_uri())
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    os.environ.pop("SPARK_HOME", None)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    return configure_spark_with_delta_pip(builder).getOrCreate()


def _measure_table(
    spark: SparkSession,
    name: str,
    dataframe,
    query_runs: int,
    optimize_seconds: float | None = None,
) -> dict:
    detail = dataframe.detail().first()
    size_bytes = int(detail["sizeInBytes"])
    file_count = int(detail["numFiles"])
    def query() -> int:
        return dataframe.toDF().where(
            F.col("date") == F.lit(TARGET_DATE)
        ).count()

    expected_rows = query()
    timings = []
    for _ in range(query_runs):
        started = time.perf_counter()
        actual_rows = query()
        timings.append((time.perf_counter() - started) * 1000)
        if actual_rows != expected_rows:
            raise RuntimeError(
                f"{name} returned {actual_rows} rows; expected {expected_rows}"
            )

    return {
        "layout": name,
        "table_size_bytes": size_bytes,
        "data_file_count": file_count,
        "average_data_file_size_bytes": (
            round(size_bytes / file_count, 2) if file_count else 0
        ),
        "target_date_rows": expected_rows,
        "query_runs": query_runs,
        "median_query_time_ms": round(statistics.median(timings), 3),
        "query_times_ms": [round(value, 3) for value in timings],
        "optimize_seconds": (
            round(optimize_seconds, 3)
            if optimize_seconds is not None
            else None
        ),
    }


def run_benchmark(row_count: int, query_runs: int) -> dict:
    if row_count <= 0:
        raise ValueError("row_count must be positive")
    if query_runs <= 0:
        raise ValueError("query_runs must be positive")

    with tempfile.TemporaryDirectory(prefix="partitioning-benchmark-") as root:
        root_path = Path(root)
        warehouse = root_path / "warehouse"
        warehouse.mkdir()
        spark = _build_spark(warehouse)
        try:
            source = (
                spark.range(row_count)
                .withColumn(
                    "date",
                    F.date_add(
                        F.lit(START_DATE),
                        (F.col("id") % DATE_COUNT).cast("int"),
                    ),
                )
                .withColumn(
                    "metric_value",
                    (F.col("id") % 1000).cast("long"),
                )
                .select(
                    F.col("id").cast("long"),
                    F.col("date").cast("date"),
                    F.col("metric_value").cast("long"),
                )
            )
            source.cache()
            source.count()

            unpartitioned_path = root_path / "unpartitioned"
            started = time.perf_counter()
            source.write.format("delta").mode("overwrite").save(
                unpartitioned_path.as_uri()
            )
            unpartitioned_write_seconds = time.perf_counter() - started
            unpartitioned = DeltaTable.forPath(
                spark, unpartitioned_path.as_uri()
            )
            unpartitioned_result = _measure_table(
                spark,
                "no_partitioning",
                unpartitioned,
                query_runs,
            )
            unpartitioned_result["write_seconds"] = round(
                unpartitioned_write_seconds, 3
            )

            partitioned_path = root_path / "partition_by_date"
            started = time.perf_counter()
            (
                source.write.format("delta")
                .mode("overwrite")
                .partitionBy("date")
                .save(partitioned_path.as_uri())
            )
            partitioned_write_seconds = time.perf_counter() - started
            partitioned = DeltaTable.forPath(
                spark, partitioned_path.as_uri()
            )
            partitioned_result = _measure_table(
                spark,
                "partition_by_date",
                partitioned,
                query_runs,
            )
            partitioned_result["write_seconds"] = round(
                partitioned_write_seconds, 3
            )

            table_name = f"partition_cluster_{uuid.uuid4().hex}"
            source.createOrReplaceTempView("partition_benchmark_source")
            started = time.perf_counter()
            spark.sql(
                f"CREATE TABLE {table_name} USING DELTA "
                "CLUSTER BY (date) AS "
                "SELECT * FROM partition_benchmark_source"
            )
            cluster_write_seconds = time.perf_counter() - started
            started = time.perf_counter()
            spark.sql(f"OPTIMIZE {table_name}")
            optimize_seconds = time.perf_counter() - started
            clustered = DeltaTable.forName(spark, table_name)
            clustered_result = _measure_table(
                spark,
                "liquid_cluster_by_date",
                clustered,
                query_runs,
                optimize_seconds,
            )
            clustered_result["write_seconds"] = round(
                cluster_write_seconds, 3
            )

            return {
                "environment": {
                    "execution": "local Spark/Delta; no AWS or Databricks",
                    "pyspark_version": version("pyspark"),
                    "delta_spark_version": version("delta-spark"),
                },
                "dataset": {
                    "kind": "deterministic synthetic data",
                    "rows": row_count,
                    "date_count": DATE_COUNT,
                    "target_date": TARGET_DATE.isoformat(),
                },
                "results": [
                    unpartitioned_result,
                    partitioned_result,
                    clustered_result,
                ],
            }
        finally:
            spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Compare local Delta data layouts on synthetic data"
    )
    parser.add_argument("--rows", type=int, default=20000)
    parser.add_argument("--query-runs", type=int, default=3)
    args = parser.parse_args()
    print(json.dumps(run_benchmark(args.rows, args.query_runs), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
