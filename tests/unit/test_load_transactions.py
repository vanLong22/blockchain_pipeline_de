import os
from datetime import date, datetime, timezone
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipelines.bronze.load_transactions import TABLE_NAME, load_transactions


def _as_python_value(value):
    if hasattr(value, "asDict"):
        return {
            key: _as_python_value(item)
            for key, item in value.asDict().items()
        }
    if isinstance(value, list):
        return [_as_python_value(item) for item in value]
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("test-load-transactions")
        .config("spark.sql.warehouse.dir", warehouse.as_uri())
        .config("spark.sql.shuffle.partitions", "1")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
    )
    with patch.dict(os.environ):
        os.environ.pop("SPARK_HOME", None)
        session = configure_spark_with_delta_pip(builder).getOrCreate()
        session.sparkContext.setLogLevel("ERROR")
        try:
            yield session
        finally:
            session.stop()


def test_load_transactions_preserves_sample_values_and_replaces_date(
    spark,
    tmp_path,
):
    sample_path = (
        "sample_data/transactions/date=2026-12-19/"
        "part-00000-80e33b13-c50e-4a52-bc50-a92b570300f8-c000.snappy.parquet"
    )
    sample_file = pq.ParquetFile(sample_path)
    batch = next(sample_file.iter_batches(batch_size=5))
    sample_rows = batch.to_pylist()
    small_sample_path = tmp_path / "sample_subset.parquet"
    pq.write_table(
        pa.Table.from_batches([batch]),
        small_sample_path,
        use_deprecated_int96_timestamps=True,
    )

    table_path = (tmp_path / "bronze-transactions").as_uri()
    partition_date = date(2026, 12, 19)
    load_transactions(
        spark,
        partition_date,
        str(small_sample_path),
        table_path,
    )

    first_load = (
        spark.table(TABLE_NAME)
        .where(f"date = '{partition_date.isoformat()}'")
        .collect()
    )
    assert len(first_load) == len(sample_rows)
    assert all(row.source_file.endswith("sample_subset.parquet") for row in first_load)
    assert all(row.ingested_at is not None for row in first_load)

    expected_by_txid = {row["txid"]: row for row in sample_rows}
    for actual in first_load:
        expected = expected_by_txid[actual.txid]
        for column in sample_file.schema_arrow.names:
            assert _as_python_value(actual[column]) == expected[column]

    load_transactions(
        spark,
        partition_date,
        str(small_sample_path),
        table_path,
    )
    second_load = (
        spark.table(TABLE_NAME)
        .where(f"date = '{partition_date.isoformat()}'")
        .collect()
    )
    assert len(second_load) == len(sample_rows)


def test_empty_partition_does_not_write(spark, tmp_path):
    empty_path = tmp_path / "empty.parquet"
    pq.write_table(
        pa.Table.from_pylist([], schema=pq.read_schema(
            "sample_data/transactions/date=2026-12-19/"
            "part-00000-80e33b13-c50e-4a52-bc50-a92b570300f8-c000.snappy.parquet"
        )),
        empty_path,
    )

    with pytest.raises(ValueError, match="No transactions found"):
        load_transactions(
            spark,
            date(2026, 12, 20),
            str(empty_path),
            (tmp_path / "empty-delta").as_uri(),
        )
