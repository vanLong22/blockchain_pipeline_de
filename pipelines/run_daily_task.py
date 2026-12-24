import argparse
import os
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from dotenv import load_dotenv


def _ensure_repo_root_on_path() -> None:
    if "__file__" in globals():
        root = Path(__file__).resolve().parent.parent
    else:
        root = next(
            (
                Path(entry).resolve().parent
                for entry in sys.path
                if entry.endswith("/pipelines") or entry.endswith("\\pipelines")
            ),
            Path.cwd(),
        )
    root_str = str(root)
    if root_str not in sys.path:
        sys.path.insert(0, root_str)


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


def _dates(start_date: date, end_date: date):
    if end_date < start_date:
        raise ValueError("end_date must be on or after start_date")
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--task-key",
        required=True,
        choices=(
            "bronze",
            "silver",
            "silver_quality_checks",
            "gold",
            "gold_quality_checks",
        ),
    )
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--max-fee-rate", type=Decimal, default=None,)
    parser.add_argument("--date-offset-days", type=int, default=0,)


    args = parser.parse_args(argv)
    if args.date_offset_days:
        delta = timedelta(days=args.date_offset_days)
        args.start_date += delta
        args.end_date += delta


    load_dotenv()
    region = args.region.strip()
    bucket = args.bucket.removeprefix("s3://").removeprefix("s3a://").rstrip("/")

    _ensure_repo_root_on_path()
    _ensure_aws_credentials_from_databricks_secrets()

    from pipelines.bronze.load_transactions import _build_spark_session

    _ensure_aws_credentials_from_databricks_secrets()
    spark = _build_spark_session(region)
    try:
        if args.task_key == "bronze":
            from pipelines.bronze.load_transactions import load_transactions

            for process_date in _dates(args.start_date, args.end_date):
                load_transactions(
                    spark,
                    process_date,
                    f"s3a://{bucket}/v1.0/btc/transactions/date={process_date}/",
                    f"s3a://{bucket}/bronze/transactions",
                )
        elif args.task_key == "silver":
            from pipelines.silver.build_silver import build_silver_for_date

            for process_date in _dates(args.start_date, args.end_date):
                build_silver_for_date(spark, process_date, bucket)
        elif args.task_key == "silver_quality_checks":
            from pipelines.silver.silver_quality_checks import run_checks_for_date

            for process_date in _dates(args.start_date, args.end_date):
                run_checks_for_date(spark, process_date)
        elif args.task_key == "gold":
            from pipelines.gold.build_gold import build_gold_for_date

            for process_date in _dates(args.start_date, args.end_date):
                build_gold_for_date(spark, process_date, bucket)
        else:
            from pipelines.quality.gold_quality_checks import (
                DEFAULT_MAX_FEE_RATE,
                run_gold_quality_checks,
            )

            max_fee_rate = (
                args.max_fee_rate
                if args.max_fee_rate is not None
                else DEFAULT_MAX_FEE_RATE
            )
            run_gold_quality_checks(spark, args.start_date, args.end_date, max_fee_rate=max_fee_rate,)
    finally:
        if not os.getenv("DATABRICKS_RUNTIME_VERSION"):
            spark.stop()
    return 0


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise SystemExit(exit_code)
