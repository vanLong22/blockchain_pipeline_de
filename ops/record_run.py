from datetime import date, datetime, timezone
from typing import Iterable

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipelines.common.dq_rules import DQResult


PIPELINE_RUNS_TABLE = "ops.pipeline_runs"
DQ_RESULTS_TABLE = "ops.dq_results"

PIPELINE_RUNS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), nullable=False),
        StructField("task_name", StringType(), nullable=False),
        StructField("process_date", DateType(), nullable=False),
        StructField("rows_in", LongType(), nullable=False),
        StructField("rows_out", LongType(), nullable=False),
        StructField("rows_quarantined", LongType(), nullable=False),
        StructField("duration_seconds", DoubleType(), nullable=False),
        StructField("status", StringType(), nullable=False),
    ]
)

DQ_RESULTS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), nullable=False),
        StructField("task_name", StringType(), nullable=False),
        StructField("process_date", DateType(), nullable=False),
        StructField("rule_name", StringType(), nullable=False),
        StructField("table_name", StringType(), nullable=False),
        StructField("failed_rows", LongType(), nullable=False),
        StructField("total_rows", LongType(), nullable=False),
        StructField("threshold", LongType(), nullable=False),
        StructField("passed", BooleanType(), nullable=False),
        StructField("severity", StringType(), nullable=False),
        StructField("recorded_at", TimestampType(), nullable=False),
    ]
)


def require_ops_tables(spark: SparkSession) -> None:
    missing = [
        table
        for table in (PIPELINE_RUNS_TABLE, DQ_RESULTS_TABLE)
        if not spark.catalog.tableExists(table)
    ]
    if missing:
        raise RuntimeError(
            "Required ops tables are missing: "
            f"{', '.join(missing)}. Review and run "
            "ops/sql/create_ops_tables.sql in the target catalog before "
            "starting this task."
        )


def record_run(
    spark: SparkSession,
    run_id: str,
    task_name: str,
    process_date: date,
    rows_in: int,
    rows_out: int,
    rows_quarantined: int,
    duration_seconds: float,
    status: str,
) -> None:
    require_ops_tables(spark)
    row = (
        run_id,
        task_name,
        process_date,
        rows_in,
        rows_out,
        rows_quarantined,
        duration_seconds,
        status,
    )
    spark.createDataFrame([row], PIPELINE_RUNS_SCHEMA).write.mode(
        "append"
    ).saveAsTable(PIPELINE_RUNS_TABLE)


def record_dq_results(
    spark: SparkSession,
    run_id: str,
    task_name: str,
    process_date: date,
    results: Iterable[DQResult],
) -> None:
    rows = [
        (
            run_id,
            task_name,
            process_date,
            result.rule_name,
            result.table,
            result.failed_rows,
            result.total_rows,
            result.threshold,
            result.passed,
            result.severity,
            datetime.now(timezone.utc).replace(tzinfo=None),
        )
        for result in results
    ]
    if not rows:
        return
    require_ops_tables(spark)
    spark.createDataFrame(rows, DQ_RESULTS_SCHEMA).write.mode(
        "append"
    ).saveAsTable(DQ_RESULTS_TABLE)
