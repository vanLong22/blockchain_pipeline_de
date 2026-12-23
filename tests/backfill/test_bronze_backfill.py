import os
import sys
from datetime import date, timedelta
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pipelines.bronze.load_transactions as bronze_loader


SAMPLE_PATH = (
    "sample_data/transactions/date=2026-12-19/"
    "part-00000-80e33b13-c50e-4a52-bc50-a92b570300f8-c000.snappy.parquet"
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("backfill-warehouse")
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("test-bronze-backfill")
        .config("spark.sql.warehouse.dir", warehouse.as_uri())
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
    )
    with patch.dict(os.environ):
        os.environ.pop("SPARK_HOME", None)
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _write_sample_partition(source_path, target_path):
    sample = pq.ParquetFile(source_path)
    batch = next(sample.iter_batches(batch_size=2))
    pq.write_table(
        pa.Table.from_batches([batch]),
        target_path,
        use_deprecated_int96_timestamps=True,
    )


def test_backfill_range_reuses_daily_loader_and_is_repeatable(
    spark,
    tmp_path,
    monkeypatch,
):
    source_path = tmp_path / "sample.parquet"
    _write_sample_partition(SAMPLE_PATH, source_path)

    table_name = f"bronze.backfill_{uuid4().hex}"
    monkeypatch.setattr(bronze_loader, "TABLE_NAME", table_name)
    delta_path = (tmp_path / "bronze-backfill-delta").as_uri()
    start_date = date(2026, 12, 18)
    end_date = date(2026, 12, 20)
    dates = [
        start_date + timedelta(days=offset)
        for offset in range((end_date - start_date).days + 1)
    ]

    for process_date in dates:
        bronze_loader.load_transactions(
            spark, process_date, str(source_path), delta_path
        )
    first_counts = {
        process_date: (
            spark.table(table_name)
            .where(f"date = '{process_date.isoformat()}'")
            .count()
        )
        for process_date in dates
    }

    for process_date in dates:
        bronze_loader.load_transactions(
            spark, process_date, str(source_path), delta_path
        )
    second_counts = {
        process_date: (
            spark.table(table_name)
            .where(f"date = '{process_date.isoformat()}'")
            .count()
        )
        for process_date in dates
    }

    assert len(set(first_counts.values())) == 1
    assert first_counts == second_counts
    assert spark.table(table_name).select("date", "txid").distinct().count() == (
        first_counts[dates[0]] * len(dates)
    )
