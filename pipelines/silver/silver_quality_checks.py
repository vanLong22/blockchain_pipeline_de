import argparse
import os
import time
import uuid
from datetime import date
from typing import Optional

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

from ops.record_run import (
    record_dq_results,
    record_run,
    require_ops_tables,
)
from pipelines.common.dq_rules import (
    DQResult,
    check_unique_txid_index,
    transaction_rules,
)


TRANSACTIONS_TABLE = "silver.transactions"
INPUTS_TABLE = "silver.tx_inputs"
OUTPUTS_TABLE = "silver.tx_outputs"


def run_checks_for_date(
    spark: SparkSession,
    process_date: date,
) -> list[DQResult]:
    require_ops_tables(spark)
    run_id = str(uuid.uuid4())
    started_at = time.monotonic()
    transactions = spark.table(TRANSACTIONS_TABLE).where(
        col("date") == lit(process_date)
    )
    inputs = spark.table(INPUTS_TABLE).where(col("date") == lit(process_date))
    outputs = spark.table(OUTPUTS_TABLE).where(col("date") == lit(process_date))

    rows_in = 0
    file_count = 0
    status = "failed"
    try:
        rows_in = transactions.count()
        file_count = transactions.select("source_file").distinct().count()
        results = transaction_rules(transactions)
        results.extend(
            [
                check_unique_txid_index(
                    inputs,
                    table=INPUTS_TABLE,
                ),
                check_unique_txid_index(
                    outputs,
                    table=OUTPUTS_TABLE,
                ),
            ]
        )
        record_dq_results(
            spark,
            run_id,
            "silver_dq_checks",
            process_date,
            results,
        )
        failed_errors = [
            result
            for result in results
            if not result.passed and result.severity == "error"
        ]
        status = "failed" if failed_errors else "success"
        if failed_errors:
            failed_rules = ", ".join(
                result.rule_name for result in failed_errors
            )
            raise RuntimeError(
                f"Data quality error rules failed: {failed_rules}"
            )
        return results
    finally:
        record_run(
            spark=spark,
            run_id=run_id,
            task_name="silver_dq_checks",
            process_date=process_date,
            rows_in=rows_in,
            rows_out=rows_in,
            rows_quarantined=0,
            duration_seconds=time.monotonic() - started_at,
            status=status,
            file_count=file_count,
        )


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Silver data quality checks for one process date"
    )
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    args = parser.parse_args(argv)

    load_dotenv()
    region = os.getenv("AWS_REGION", "").strip()
    if not region:
        parser.error("AWS_REGION is required")

    from pipelines.bronze.load_transactions import _build_spark_session

    spark = _build_spark_session(region)
    try:
        results = run_checks_for_date(spark, args.date)
        for result in results:
            print(result)
    finally:
        if not os.getenv("DATABRICKS_RUNTIME_VERSION"):
            spark.stop()
    return 0



if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise SystemExit(exit_code)

