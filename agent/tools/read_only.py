"""Narrow read-only tool contract for a Databricks diagnostics provider."""

from datetime import date
from typing import Any, Protocol


class ReadOnlyDiagnosticTools(Protocol):
    """Only expose fixed read operations; do not provide arbitrary SQL or writes."""

    def fetch_failed_job_run_logs(self, run_id: str) -> str:
        """Return logs for a failed job run."""

    def query_pipeline_runs(
        self,
        process_date: date,
        limit: int,
    ) -> list[dict[str, Any]]:
        """Read rows for the failed process date from ops.pipeline_runs."""

    def describe_table_detail(self, table_name: str) -> dict[str, Any]:
        """Return the result of DESCRIBE DETAIL for an allowlisted table."""

    def compare_yesterday_today_schema(
        self,
        table_name: str,
        yesterday: date,
        today: date,
    ) -> dict[str, Any]:
        """Compare schemas observed for yesterday and today, without mutation."""


ALLOWED_TABLE_PREFIXES = ("bronze.", "silver.", "gold.", "ops.")


def validate_table_name(table_name: str) -> str:
    normalized = table_name.strip().lower()
    if not any(normalized.startswith(prefix) for prefix in ALLOWED_TABLE_PREFIXES):
        raise ValueError("table must be in bronze, silver, gold, or ops")
    parts = normalized.split(".")
    if len(parts) != 2 or not all(part.replace("_", "").isalnum() for part in parts):
        raise ValueError("table name must be a simple schema.table identifier")
    return normalized
