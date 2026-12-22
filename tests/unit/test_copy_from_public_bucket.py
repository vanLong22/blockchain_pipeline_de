from datetime import date
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from ingestion.copy_from_public_bucket import (
    SOURCE_BUCKET,
    configure_run_logger,
    copy_object,
    iter_dates,
    object_is_already_copied,
    parse_s3_uri,
    validate_environment,
)


def test_iter_dates_is_inclusive():
    assert list(iter_dates(date(2026, 1, 1), date(2026, 1, 3))) == [
        date(2026, 1, 1),
        date(2026, 1, 2),
        date(2026, 1, 3),
    ]


def test_iter_dates_rejects_reverse_range():
    with pytest.raises(ValueError, match="on or after"):
        list(iter_dates(date(2026, 1, 2), date(2026, 1, 1)))


def test_parse_s3_uri_accepts_bucket_name_and_uri():
    assert parse_s3_uri("my-bucket") == ("my-bucket", "")
    assert parse_s3_uri("s3://my-bucket") == ("my-bucket", "")


@pytest.mark.parametrize(
    "value",
    ["", "my-bucket/path", "s3://my-bucket/path"],
)
def test_parse_s3_uri_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        parse_s3_uri(value)


def test_validate_environment_rejects_source_bucket(monkeypatch):
    monkeypatch.setenv("AWS_REGION", "us-east-2")
    with pytest.raises(ValueError, match="must not be"):
        validate_environment(SOURCE_BUCKET)


def test_validate_environment_rejects_different_region(monkeypatch):
    monkeypatch.setenv("AWS_REGION", "us-west-2")
    with pytest.raises(ValueError, match="same-region"):
        validate_environment("destination-bucket")


def test_object_is_already_copied_matches_size():
    class Client:
        def head_object(self, **kwargs):
            return {"ContentLength": 123}

    assert object_is_already_copied(
        Client(),
        "destination-bucket",
        {
            "key": "v1.0/btc/transactions/date=2026-01-01/a.parquet",
            "size": 123,
        },
    )


def test_object_is_already_copied_skips_only_matching_size():
    class Client:
        def head_object(self, **kwargs):
            return {"ContentLength": 122}

    assert not object_is_already_copied(
        Client(),
        "destination-bucket",
        {
            "key": "v1.0/btc/transactions/date=2026-01-01/a.parquet",
            "size": 123,
        },
    )


def test_object_is_already_copied_handles_missing_object():
    class Client:
        def head_object(self, **kwargs):
            raise ClientError(
                {"Error": {"Code": "404", "Message": "Not Found"}},
                "HeadObject",
            )

    assert not object_is_already_copied(
        Client(),
        "destination-bucket",
        {
            "key": "v1.0/btc/transactions/date=2026-01-01/a.parquet",
            "size": 123,
        },
    )


def test_copy_object_never_writes_to_source():
    class Client:
        def __init__(self):
            self.calls = []

        def copy(self, copy_source, destination_bucket, key):
            self.calls.append((copy_source, destination_bucket, key))

    client = Client()
    item = {
        "key": "v1.0/btc/transactions/date=2026-01-01/a.parquet",
        "size": 123,
    }
    copy_object(client, "destination-bucket", item)

    assert client.calls == [
        (
            {
                "Bucket": SOURCE_BUCKET,
                "Key": item["key"],
            },
            "destination-bucket",
            item["key"],
        )
    ]


def test_configure_run_logger_creates_unique_run_log(tmp_path: Path):
    logger, log_path = configure_run_logger(tmp_path)
    logger.info("test_run_event")
    for handler in logger.handlers:
        handler.flush()

    assert log_path.parent == tmp_path
    assert log_path.exists()
    assert "test_run_event" in log_path.read_text(encoding="utf-8")