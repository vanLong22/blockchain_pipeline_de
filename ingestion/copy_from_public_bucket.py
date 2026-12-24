import argparse
import json
import logging
import os
import sys
import time
import uuid
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

SOURCE_BUCKET = "aws-public-blockchain"
SOURCE_PREFIX = "v1.0/btc/transactions"
SOURCE_REGION = "us-east-2"


def configure_run_logger(
    log_directory: Path | None = None,
) -> tuple[logging.Logger, Path]:
    run_id = uuid.uuid4().hex
    if log_directory is None:
        if "__file__" in globals():
            base_dir = Path(__file__).resolve().parent.parent
        else:
            base_dir = Path(os.getenv("TMPDIR", "/tmp"))
        log_directory = base_dir / "logs" / "ingestion"

    
    log_directory.mkdir(parents=True, exist_ok=True)
    log_path = log_directory / (
        f"copy_from_public_bucket_{datetime.now(UTC):%Y%m%dT%H%M%SZ}_"
        f"{run_id[:8]}.log"
    )

    logger = logging.getLogger(f"copy_from_public_bucket.{run_id}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    formatter = logging.Formatter(
        "%(asctime)sZ %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    formatter.converter = time.gmtime

    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    return logger, log_path


def parse_s3_uri(value: str) -> tuple[str, str]:
    value = value.strip()
    value = value.removeprefix("s3://")
    if not value or "/" in value:
        raise ValueError("S3_BUCKET must be a bucket name or an s3://bucket URI")
    return value, ""


def parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"{value} is not a valid YYYY-MM-DD date"
        ) from exc


def iter_dates(start_date: date, end_date: date) -> Iterable[date]:
    if end_date < start_date:
        raise ValueError("end_date must be on or after start_date")
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def list_partition_objects(
    s3_client,
    start_date: date,
    end_date: date,
) -> list[dict]:
    objects: list[dict] = []
    for partition_date in iter_dates(start_date, end_date):
        prefix = f"{SOURCE_PREFIX}/date={partition_date.isoformat()}/"
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=SOURCE_BUCKET, Prefix=prefix):
            for item in page.get("Contents", []):
                if item["Key"].startswith(prefix):
                    objects.append(
                        {
                            "key": item["Key"],
                            "size": int(item["Size"]),
                        }
                    )
    return objects


def destination_key(source_key: str) -> str:
    return source_key


def object_is_already_copied(
    s3_client,
    destination_bucket: str,
    source_object: dict,
) -> bool:
    key = destination_key(source_object["key"])
    try:
        response = s3_client.head_object(
            Bucket=destination_bucket,
            Key=key,
        )
        return int(response["ContentLength"]) == int(source_object["size"])
    except ClientError as exc:
        error_code = exc.response["Error"]["Code"]
        if error_code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def copy_object(
    s3_client,
    destination_bucket: str,
    source_object: dict,
    logger: logging.Logger | None = None,
) -> None:
    key = destination_key(source_object["key"])
    if logger:
        logger.info(
            "copy_started source_key=%s destination_key=%s size_bytes=%d",
            source_object["key"],
            key,
            source_object["size"],
        )
    s3_client.copy(
        {"Bucket": SOURCE_BUCKET, "Key": source_object["key"]},
        destination_bucket,
        key,
    )
    if logger:
        logger.info("copy_complete source_key=%s", source_object["key"])


def write_manifest(
    s3_client,
    destination_bucket: str,
    manifest_key: str,
    copied_files: list[dict],
    start_date: date,
    end_date: date,
) -> None:
    metadata = {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "source_bucket": SOURCE_BUCKET,
        "destination_bucket": destination_bucket,
        "copied_count": len(copied_files),
        "generated_at": datetime.now(UTC).isoformat(),
    }
    lines = [json.dumps(metadata, ensure_ascii=False)]
    lines.extend(json.dumps(record, ensure_ascii=False) for record in copied_files)
    s3_client.put_object(
        Bucket=destination_bucket,
        Key=manifest_key,
        Body=("\n".join(lines) + "\n").encode("utf-8"),
        ContentType="application/x-ndjson",
    )


def get_bucket_region(s3_client, bucket: str) -> str | None:
    response = s3_client.get_bucket_location(Bucket=bucket)
    location = response.get("LocationConstraint")
    return location or "us-east-1"


def validate_environment(destination_bucket: str) -> str:
    region = os.getenv("AWS_REGION", "").strip()
    if not region:
        raise ValueError("AWS_REGION is required in .env")
    if region != SOURCE_REGION:
        raise ValueError(
            f"Target region must be {SOURCE_REGION} for same-region server-side copy; "
            f"AWS_REGION is {region}"
        )
    if destination_bucket == SOURCE_BUCKET:
        raise ValueError("Destination bucket must not be the public source bucket")
    return region


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Copy BTC transaction date partitions using S3 server-side copy"
    )
    parser.add_argument("--start-date", required=True, type=parse_date)
    parser.add_argument("--end-date", required=True, type=parse_date)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List and summarize objects without copying or writing a manifest",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute real server-side copy",
    )
    parser.add_argument(
        "--enabled",
        choices=("true", "false"),
        default="true",
        help="Skip all S3 access when the optional copy stage is disabled",
    )
    parser.add_argument("--destination-bucket")
    parser.add_argument("--region")
    parser.add_argument(
        "--manifest-prefix",
        default="manifests/copy_from_public_bucket",
    )
    parser.add_argument(
        "--date-offset-days",
        type=int,
        default=0,
        help="Shift start_date and end_date by this number of days (e.g. -1 for yesterday UTC)",
    )

    return parser


def _ensure_aws_credentials_from_databricks_secrets() -> None:
    if os.getenv("AWS_ACCESS_KEY_ID") and os.getenv("AWS_SECRET_ACCESS_KEY"):
        return
    if not os.getenv("DATABRICKS_RUNTIME_VERSION"):
        return
    from databricks.sdk import WorkspaceClient

    scope = os.getenv("DATABRICKS_SECRET_SCOPE", "btc-lakehouse")
    client = WorkspaceClient()
    os.environ["AWS_ACCESS_KEY_ID"] = client.dbutils.secrets.get(
        scope=scope,
        key="aws_access_key_id",
    )
    os.environ["AWS_SECRET_ACCESS_KEY"] = client.dbutils.secrets.get(
        scope=scope,
        key="aws_secret_access_key",
    )


def _run(
    argv: list[str] | None = None,
    logger: logging.Logger | None = None,
) -> int:
    load_dotenv()
    parser = build_parser()
    parsed = parser.parse_args(argv)
    if parsed.date_offset_days:
        delta = timedelta(days=parsed.date_offset_days)
        parsed.start_date += delta
        parsed.end_date += delta
    if parsed.enabled == "false":
        if logger:
            logger.info("copy_disabled no_source_or_destination_access=true")
        print(json.dumps({"copy_enabled": False, "copied_count": 0}))
        return 0
    if logger:
        logger.info(
            "run_parameters start_date=%s end_date=%s dry_run=%s",
            parsed.start_date.isoformat(),
            parsed.end_date.isoformat(),
            parsed.dry_run or not parsed.execute,
        )

    if parsed.dry_run and parsed.execute:
        parser.error("--dry-run and --execute cannot be used together")
    if not parsed.dry_run and not parsed.execute:
        parsed.dry_run = True

    destination_uri = (
        parsed.destination_bucket or os.getenv("S3_BUCKET", "")
    ).strip()
    if not destination_uri:
        parser.error("--destination-bucket or S3_BUCKET is required")
    destination_bucket, _ = parse_s3_uri(destination_uri)

    region = (parsed.region or os.getenv("AWS_REGION", "")).strip()
    if not region:
        parser.error("--region or AWS_REGION is required")
    try:
        if region != SOURCE_REGION:
            raise ValueError(
                f"Target region must be {SOURCE_REGION} for same-region server-side copy; "
                f"AWS_REGION is {region}"
            )
        if destination_bucket == SOURCE_BUCKET:
            raise ValueError("Destination bucket must not be the public source bucket")
    except ValueError as exc:
        parser.error(str(exc))

    unsigned_source = boto3.client(
        "s3",
        region_name=SOURCE_REGION,
        config=Config(signature_version=UNSIGNED),
    )
    _ensure_aws_credentials_from_databricks_secrets()
    signed_destination = boto3.client("s3", region_name=SOURCE_REGION)


    if logger:
        logger.info(
            "listing_source_objects source_bucket=%s source_prefix=%s",
            SOURCE_BUCKET,
            SOURCE_PREFIX,
        )
    objects = list_partition_objects(
        unsigned_source,
        parsed.start_date,
        parsed.end_date,
    )
    total_size = sum(item["size"] for item in objects)
    if logger:
        logger.info(
            "source_listing_complete object_count=%d total_size_bytes=%d",
            len(objects),
            total_size,
        )

    skipped = [
        item
        for item in objects
        if object_is_already_copied(
            signed_destination,
            destination_bucket,
            item,
        )
    ]
    to_copy = [item for item in objects if item not in skipped]
    if logger:
        logger.info(
            "destination_check_complete already_copied_count=%d copy_count=%d",
            len(skipped),
            len(to_copy),
        )

    print(
        json.dumps(
            {
                "object_count": len(objects),
                "total_size_bytes": total_size,
                "already_copied_count": len(skipped),
                "copy_count": len(to_copy),
                "dry_run": parsed.dry_run,
                "source": (
                    f"s3://{SOURCE_BUCKET}/{SOURCE_PREFIX}/"
                    f"date={parsed.start_date.isoformat()}/"
                ),
                "destination_bucket": destination_bucket,
            },
            ensure_ascii=False,
        )
    )

    if parsed.dry_run:
        if logger:
            logger.info("dry_run_complete no_copy_or_manifest_written=true")
        return 0

    target_region = get_bucket_region(signed_destination, destination_bucket)
    if target_region != SOURCE_REGION:
        raise ValueError(
            f"Destination bucket region is {target_region}; "
            f"it must be {SOURCE_REGION}"
        )

    copied_files: list[dict] = []
    for item in to_copy:
        copy_object(signed_destination, destination_bucket, item, logger)
        copied_files.append(
            {
                "source_key": item["key"],
                "destination_key": destination_key(item["key"]),
                "size_bytes": item["size"],
            }
        )

    manifest_key = (
        f"{parsed.manifest_prefix.rstrip('/')}/"
        f"{parsed.start_date.isoformat()}_{parsed.end_date.isoformat()}.jsonl"
    )
    if logger:
        logger.info("manifest_write_started manifest_key=%s", manifest_key)
    write_manifest(
        signed_destination,
        destination_bucket,
        manifest_key,
        copied_files,
        parsed.start_date,
        parsed.end_date,
    )
    if logger:
        logger.info(
            "manifest_write_complete manifest_key=%s copied_count=%d",
            manifest_key,
            len(copied_files),
        )
    print(
        json.dumps(
            {
                "copied_count": len(copied_files),
                "manifest": f"s3://{destination_bucket}/{manifest_key}",
            },
            ensure_ascii=False,
        )
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    logger, log_path = configure_run_logger()
    started_at = datetime.now(UTC)
    logger.info("run_started log_file=%s", log_path)
    try:
        result = _run(argv, logger)
    except SystemExit as exc:
        if exc.code in (0, None):
            logger.info("run_finished exit_code=0")
        else:
            logger.error("run_failed exit_code=%s", exc.code)
        raise
    except Exception:
        logger.exception("run_failed")
        raise
    else:
        logger.info("run_completed exit_code=%d", result)
        return result
    finally:
        duration_seconds = (
            datetime.now(UTC) - started_at
        ).total_seconds()
        logger.info("run_duration_seconds=%.3f", duration_seconds)
        for handler in logger.handlers[:]:
            handler.flush()
            handler.close()
            logger.removeHandler(handler)


if __name__ == "__main__":
    try:
        exit_code = main()
    except (ClientError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        raise SystemExit(1)
    if exit_code:
        raise SystemExit(exit_code)
