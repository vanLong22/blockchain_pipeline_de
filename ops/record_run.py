import logging
import os
from datetime import date, datetime, timezone
from typing import Iterable

from delta.tables import DeltaTable
from dotenv import load_dotenv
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


logger = logging.getLogger(__name__)

PIPELINE_RUNS_TABLE = "ops.pipeline_runs"
PIPELINE_ALERTS_TABLE = "ops.pipeline_alerts"
DQ_RESULTS_TABLE = "ops.dq_results"
DEFAULT_ROW_DROP_THRESHOLD_PERCENT = 20.0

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
        StructField("file_count", LongType(), nullable=False),
    ]
)

PIPELINE_ALERTS_SCHEMA = StructType(
    [
        StructField("alert_id", StringType(), nullable=False),
        StructField("run_id", StringType(), nullable=False),
        StructField("task_name", StringType(), nullable=False),
        StructField("process_date", DateType(), nullable=False),
        StructField("alert_type", StringType(), nullable=False),
        StructField("observed_drop_percent", DoubleType(), nullable=False),
        StructField("threshold_percent", DoubleType(), nullable=False),
        StructField("recorded_at", TimestampType(), nullable=False),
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


def rows_dropped_percent(rows_in: int, rows_out: int) -> float:
    if rows_in < 0 or rows_out < 0:
        raise ValueError("row counts must be non-negative")
    if rows_in == 0 or rows_out >= rows_in:
        return 0.0
    return (rows_in - rows_out) * 100.0 / rows_in


def row_drop_exceeds_threshold(
    rows_in: int,
    rows_out: int,
    threshold_percent: float,
) -> bool:
    if not 0 <= threshold_percent <= 100:
        raise ValueError("ROW_DROP_THRESHOLD_PERCENT must be between 0 and 100")
    return rows_dropped_percent(rows_in, rows_out) > threshold_percent


def _row_drop_threshold() -> float:
    load_dotenv()
    raw_threshold = os.getenv(
        "ROW_DROP_THRESHOLD_PERCENT",
        str(DEFAULT_ROW_DROP_THRESHOLD_PERCENT),
    ).strip()
    try:
        threshold = float(raw_threshold)
    except ValueError as exc:
        raise ValueError(
            "ROW_DROP_THRESHOLD_PERCENT must be a number between 0 and 100"
        ) from exc
    if not 0 <= threshold <= 100:
        raise ValueError("ROW_DROP_THRESHOLD_PERCENT must be between 0 and 100")
    return threshold


def require_ops_tables(spark: SparkSession) -> None:
    missing = [
        table
        for table in (
            PIPELINE_RUNS_TABLE,
            PIPELINE_ALERTS_TABLE,
            DQ_RESULTS_TABLE,
        )
        if not spark.catalog.tableExists(table)
    ]
    if missing:
        raise RuntimeError(
            "Required ops tables are missing: "
            f"{', '.join(missing)}. Review and run "
            "ops/sql/create_ops_tables.sql in the target catalog before "
            "starting this task."
        )


def _ensure_file_count_column(spark: SparkSession) -> None:
    if "file_count" not in spark.table(PIPELINE_RUNS_TABLE).columns:
        spark.sql(
            f"ALTER TABLE {PIPELINE_RUNS_TABLE} "
            "ADD COLUMNS (file_count BIGINT)"
        )


def _merge_run(spark: SparkSession, dataframe) -> None:
    condition = (
        "target.run_id = source.run_id "
        "AND target.task_name = source.task_name "
        "AND target.process_date = source.process_date"
    )
    DeltaTable.forName(spark, PIPELINE_RUNS_TABLE).alias("target").merge(
        dataframe.alias("source"), condition
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def _record_row_drop_alert(
    spark: SparkSession,
    run_id: str,
    task_name: str,
    process_date: date,
    rows_in: int,
    rows_out: int,
    threshold_percent: float,
) -> None:
    alert_id = f"{run_id}:{task_name}:{process_date.isoformat()}:row_drop"
    alerts = DeltaTable.forName(spark, PIPELINE_ALERTS_TABLE)
    dropped_percent = rows_dropped_percent(rows_in, rows_out)
    if row_drop_exceeds_threshold(rows_in, rows_out, threshold_percent):
        row = (
            alert_id,
            run_id,
            task_name,
            process_date,
            "row_drop_over_threshold",
            dropped_percent,
            threshold_percent,
            datetime.now(timezone.utc).replace(tzinfo=None),
        )
        dataframe = spark.createDataFrame([row], PIPELINE_ALERTS_SCHEMA)
        alerts.alias("target").merge(
            dataframe.alias("source"), "target.alert_id = source.alert_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        logger.warning(
            "row_drop_alert task=%s process_date=%s observed_drop_percent=%.2f threshold_percent=%.2f",
            task_name,
            process_date.isoformat(),
            dropped_percent,
            threshold_percent,
        )
        return

    alerts.delete(f"alert_id = '{alert_id}'")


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
    file_count: int = 0,
) -> None:
    if min(rows_in, rows_out, rows_quarantined, file_count) < 0:
        raise ValueError("run metrics must be non-negative")
    require_ops_tables(spark)
    _ensure_file_count_column(spark)
    row = (
        run_id,
        task_name,
        process_date,
        rows_in,
        rows_out,
        rows_quarantined,
        duration_seconds,
        status,
        file_count,
    )
    dataframe = spark.createDataFrame([row], PIPELINE_RUNS_SCHEMA)
    _merge_run(spark, dataframe)
    _record_row_drop_alert(
        spark,
        run_id,
        task_name,
        process_date,
        rows_in,
        rows_out,
        _row_drop_threshold(),
    )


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
    dataframe = spark.createDataFrame(rows, DQ_RESULTS_SCHEMA)
    condition = (
        "target.run_id = source.run_id "
        "AND target.task_name = source.task_name "
        "AND target.process_date = source.process_date "
        "AND target.rule_name = source.rule_name "
        "AND target.table_name = source.table_name"
    )
    (
        DeltaTable.forName(spark, DQ_RESULTS_TABLE)
        .alias("target")
        .merge(dataframe.alias("source"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
