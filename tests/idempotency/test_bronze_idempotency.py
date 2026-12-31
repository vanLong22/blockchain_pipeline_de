import os
import sys
from datetime import date, timedelta
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from delta.tables import DeltaTable

import pipelines.bronze.load_transactions as bronze_loader

SAMPLE_PATH = (
    "sample_data/transactions/date=2026-12-19/"
    "part-00000-80e33b13-c50e-4a52-bc50-a92b570300f8-c000.snappy.parquet"
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("idempotency-warehouse")
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("test-bronze-idempotency")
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


def _write_rows(rows, schema, path):
    pq.write_table(
        pa.Table.from_pylist(rows, schema=schema),
        path,
        use_deprecated_int96_timestamps=True,
    )


def _stable_rows(dataframe):
    rows = []
    for row in dataframe.drop("ingested_at").collect():
        values = row.asDict(recursive=True)
        rows.append(values)
    return sorted(rows, key=lambda row: (row["date"], row["txid"] or ""))


def test_loading_same_date_twice_is_idempotent(spark, tmp_path, monkeypatch):
    sample = pq.ParquetFile(SAMPLE_PATH)
    rows = next(sample.iter_batches(batch_size=2)).to_pylist()
    source_path = tmp_path / "daily.parquet"
    _write_rows(rows, sample.schema_arrow, source_path)

    table_name = f"bronze.idempotency_{uuid4().hex}"
    monkeypatch.setattr(bronze_loader, "TABLE_NAME", table_name)
    delta_path = (tmp_path / "bronze-delta").as_uri()
    process_date = date(2026, 12, 19)

    first = bronze_loader.load_transactions(
        spark, process_date, str(source_path), delta_path
    )
    first_rows = _stable_rows(first)
    second = bronze_loader.load_transactions(
        spark, process_date, str(source_path), delta_path
    )
    second_rows = _stable_rows(second)

    assert second_rows == first_rows
    assert len(second_rows) == len(rows)
    assert second.select("date", "txid").distinct().count() == len(rows)


def test_late_file_merges_corrections_and_new_rows(spark, tmp_path, monkeypatch):
    sample = pq.ParquetFile(SAMPLE_PATH)
    original_rows = next(sample.iter_batches(batch_size=2)).to_pylist()
    original_path = tmp_path / "original.parquet"
    _write_rows(original_rows, sample.schema_arrow, original_path)

    corrected_row = dict(original_rows[0])
    corrected_row["fee"] = corrected_row["fee"] + 0.125
    added_row = dict(original_rows[1])
    added_row["txid"] = "late-file-added-txid"
    added_row["hash"] = "late-file-added-hash"
    corrected_rows = [corrected_row, added_row]
    late_path = tmp_path / "late-file.parquet"
    _write_rows(corrected_rows, sample.schema_arrow, late_path)

    table_name = f"bronze.late_file_{uuid4().hex}"
    monkeypatch.setattr(bronze_loader, "TABLE_NAME", table_name)
    delta_path = (tmp_path / "bronze-late-delta").as_uri()
    process_date = date(2026, 12, 19)

    bronze_loader.load_transactions(
        spark, process_date, str(original_path), delta_path
    )
    merged = bronze_loader.load_transactions(
        spark, process_date, str(late_path), delta_path
    )
    by_txid = {row.txid: row for row in merged.collect()}

    assert len(by_txid) == len(original_rows) + 1
    assert by_txid[original_rows[0]["txid"]].fee == corrected_rows[0]["fee"]
    assert by_txid[original_rows[1]["txid"]].fee == original_rows[1]["fee"]
    assert "late-file-added-txid" in by_txid


def test_identical_rows_across_source_files_are_collapsed(spark, tmp_path, monkeypatch):
    sample = pq.ParquetFile(SAMPLE_PATH)
    row = next(sample.iter_batches(batch_size=1)).to_pylist()[0]
    source_dir = tmp_path / "duplicate-files"
    source_dir.mkdir()
    _write_rows([row], sample.schema_arrow, source_dir / "a.parquet")
    _write_rows([row], sample.schema_arrow, source_dir / "b.parquet")

    table_name = f"bronze.identical_duplicates_{uuid4().hex}"
    monkeypatch.setattr(bronze_loader, "TABLE_NAME", table_name)
    delta_path = (tmp_path / "identical-duplicates-delta").as_uri()

    loaded = bronze_loader.load_transactions(
        spark,
        date(2026, 12, 19),
        str(source_dir),
        delta_path,
    )

    assert loaded.count() == 1
    assert loaded.select("date", "txid").distinct().count() == 1
    assert loaded.first()["source_file"].endswith("a.parquet")


def test_same_transaction_at_two_block_placements_keeps_latest_modified(
    spark, tmp_path, monkeypatch, caplog
):
    sample = pq.ParquetFile(SAMPLE_PATH)
    row = next(sample.iter_batches(batch_size=1)).to_pylist()[0]
    older = dict(row)
    newer = dict(row)

    older["block_number"] = 982121
    older["block_hash"] = "block-982121"
    older["last_modified"] = row["last_modified"] - timedelta(minutes=1)
    newer["block_number"] = 982106
    newer["block_hash"] = "block-982106"
    newer["last_modified"] = row["last_modified"] + timedelta(minutes=1)

    source_path = tmp_path / "two-block-placements.parquet"
    _write_rows([older, newer], sample.schema_arrow, source_path)

    table_name = f"bronze.block_placement_duplicates_{uuid4().hex}"
    monkeypatch.setattr(bronze_loader, "TABLE_NAME", table_name)
    delta_path = (tmp_path / "block-placement-delta").as_uri()

    loaded = bronze_loader.load_transactions(
        spark,
        date(2026, 12, 29),
        str(source_path),
        delta_path,
    )

    assert loaded.count() == 1
    kept = loaded.first()
    assert kept.txid == row["txid"]
    assert kept.block_number == 982106
    assert kept.block_hash == "block-982106"
    assert row["txid"] in caplog.text
    assert "block_numbers=[982106, 982121]" in caplog.text


def test_conflicting_rows_with_duplicate_merge_keys_fail_before_writing(
    spark, tmp_path, monkeypatch
):
    sample = pq.ParquetFile(SAMPLE_PATH)
    rows = next(sample.iter_batches(batch_size=2)).to_pylist()
    rows[1]["txid"] = rows[0]["txid"]
    rows[1]["fee"] = rows[0]["fee"] + 0.00000001
    source_path = tmp_path / "duplicate-keys.parquet"
    _write_rows(rows, sample.schema_arrow, source_path)

    table_name = f"bronze.duplicate_keys_{uuid4().hex}"
    monkeypatch.setattr(bronze_loader, "TABLE_NAME", table_name)
    delta_path = (tmp_path / "duplicate-keys-delta").as_uri()

    with pytest.raises(ValueError, match="duplicate MERGE keys"):
        bronze_loader.load_transactions(
            spark,
            date(2026, 12, 19),
            str(source_path),
            delta_path,
        )

    assert not DeltaTable.isDeltaTable(spark, delta_path)
