"""Read-only Databricks implementation for diagnostic tools."""

from __future__ import annotations

from datetime import date
from typing import Any

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

from agent.tools.read_only import validate_table_name


class DatabricksReadOnlyTools:
    """Read run output and table metadata using the job's Run as identity."""

    def __init__(
        self,
        spark: SparkSession,
        workspace: WorkspaceClient,
        bucket: str,
    ) -> None:
        self.spark = spark
        self.workspace = workspace
        self.bucket = bucket.removeprefix("s3://").removeprefix("s3a://").rstrip("/")

    def fetch_failed_job_run_logs(self, run_id: str) -> str:
        run = self.workspace.jobs.get_run(run_id=int(run_id))
        lines: list[str] = []
        for task in run.tasks or []:
            state = task.state
            result_state = getattr(state, "result_state", None) if state else None
            if str(result_state).split(".")[-1].upper() not in {
                "FAILED",
                "TIMEDOUT",
                "INTERNAL_ERROR",
            }:
                continue
            message = getattr(state, "state_message", "") if state else ""
            lines.append(f"task={task.task_key} state={result_state} message={message}")
            if task.run_id is None:
                continue
            try:
                output = self.workspace.jobs.get_run_output(run_id=task.run_id)
            except Exception as exc:  # noqa: BLE001 - report safe error type only
                lines.append(
                    f"task={task.task_key} output_unavailable={type(exc).__name__}"
                )
                continue
            for field in ("error", "error_trace", "logs"):
                value = getattr(output, field, None)
                if value:
                    lines.append(f"task={task.task_key} {field}={value}")
        if not lines:
            return "No failed child task output was available for this job run."
        return "\n".join(lines)

    def query_pipeline_runs(
        self,
        process_date: date,
        limit: int,
    ) -> list[dict[str, Any]]:
        rows = (
            self.spark.table("ops.pipeline_runs")
            .where(self.spark.table("ops.pipeline_runs").process_date == process_date)
            .orderBy("process_date", ascending=False)
            .limit(min(max(limit, 1), 20))
            .collect()
        )
        return [
            {
                key: value.isoformat() if hasattr(value, "isoformat") else value
                for key, value in row.asDict(recursive=True).items()
            }
            for row in rows
        ]

    def describe_table_detail(self, table_name: str) -> dict[str, Any]:
        table_name = validate_table_name(table_name)
        row = self.spark.sql(f"DESCRIBE DETAIL {table_name}").first()
        return row.asDict(recursive=True) if row else {}

    def compare_yesterday_today_schema(
        self,
        table_name: str,
        yesterday: date,
        today: date,
    ) -> dict[str, Any]:
        validate_table_name(table_name)
        schemas: dict[str, dict[str, str]] = {}
        errors: dict[str, str] = {}
        for label, partition_date in (("yesterday", yesterday), ("today", today)):
            source_path = (
                f"s3a://{self.bucket}/v1.0/btc/transactions/"
                f"date={partition_date.isoformat()}/"
            )
            try:
                schema = self.spark.read.parquet(source_path).schema
                schemas[label] = {
                    field.name: field.dataType.simpleString()
                    for field in schema.fields
                }
            except Exception as exc:  # noqa: BLE001 - do not include exception text
                errors[label] = type(exc).__name__
                schemas[label] = {}

        old_schema = schemas["yesterday"]
        new_schema = schemas["today"]
        old_names = set(old_schema)
        new_names = set(new_schema)
        changed_types = {
            name: [old_schema[name], new_schema[name]]
            for name in sorted(old_names & new_names)
            if old_schema[name] != new_schema[name]
        }
        return {
            "yesterday_schema": old_schema,
            "today_schema": new_schema,
            "added_columns": sorted(new_names - old_names),
            "removed_columns": sorted(old_names - new_names),
            "changed_types": changed_types,
            "read_errors": errors,
        }
