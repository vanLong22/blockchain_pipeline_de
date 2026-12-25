"""Budgeted, read-only diagnosis for failed Lakeflow job runs."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import date, timedelta
from typing import Any

from agent.tools.read_only import ReadOnlyDiagnosticTools, validate_table_name

TOOL_COSTS = {
    "fetch_failed_job_run_logs": 2,
    "query_pipeline_runs": 1,
    "describe_table_detail": 1,
    "compare_yesterday_today_schema": 2,
}
DEFAULT_MAX_TOOL_CALLS = 4
DEFAULT_MAX_COST_UNITS = 6


class BudgetExceeded(RuntimeError):
    pass


class DiagnosticAgent:
    def __init__(
        self,
        tools: ReadOnlyDiagnosticTools,
        *,
        max_tool_calls: int = DEFAULT_MAX_TOOL_CALLS,
        max_cost_units: int = DEFAULT_MAX_COST_UNITS,
        audit_logger: logging.Logger | None = None,
    ) -> None:
        self.tools = tools
        self.max_tool_calls = max_tool_calls
        self.max_cost_units = max_cost_units
        self.audit_logger = audit_logger or logging.getLogger("agent.tool_audit")
        self.tool_calls = 0
        self.cost_units = 0

    def _call(self, name: str, operation: Callable[[], Any]) -> Any:
        cost = TOOL_COSTS[name]
        if self.tool_calls >= self.max_tool_calls:
            raise BudgetExceeded("tool call limit reached")
        if self.cost_units + cost > self.max_cost_units:
            raise BudgetExceeded("tool cost limit reached")

        self.tool_calls += 1
        self.cost_units += cost
        event = {
            "event": "diagnostic_tool_call",
            "tool": name,
            "call_number": self.tool_calls,
            "cost_units": cost,
        }
        try:
            result = operation()
        except Exception as exc:
            self.audit_logger.info(
                "%s",
                json.dumps({**event, "status": "error", "error_type": type(exc).__name__}),
            )
            raise
        self.audit_logger.info("%s", json.dumps({**event, "status": "ok"}))
        return result

    def diagnose(
        self,
        run_id: str,
        *,
        table_name: str = "silver.transactions",
        today: date | None = None,
    ) -> dict[str, Any]:
        self.tool_calls = 0
        self.cost_units = 0
        table_name = validate_table_name(table_name)
        today = today or date.today()
        yesterday = today - timedelta(days=1)
        evidence: list[str] = []
        outputs: dict[str, Any] = {}

        calls = (
            ("logs", "fetch_failed_job_run_logs", lambda: self.tools.fetch_failed_job_run_logs(run_id)),
            (
                "pipeline_runs",
                "query_pipeline_runs",
                lambda: self.tools.query_pipeline_runs(today, 20),
            ),
            ("table_detail", "describe_table_detail", lambda: self.tools.describe_table_detail(table_name)),
            (
                "schema_comparison",
                "compare_yesterday_today_schema",
                lambda: self.tools.compare_yesterday_today_schema(
                    table_name, yesterday, today
                ),
            ),
        )
        for key, tool_name, operation in calls:
            try:
                outputs[key] = self._call(tool_name, operation)
            except Exception as exc:  # noqa: BLE001 - tool errors become evidence
                outputs[key] = None
                evidence.append(f"{key} tool unavailable ({type(exc).__name__}).")
                if isinstance(exc, BudgetExceeded):
                    break

        logs = str(outputs.get("logs") or "").lower()
        schema = outputs.get("schema_comparison") or {}
        schema_text = json.dumps(schema, default=str).lower()
        detail = outputs.get("table_detail") or {}
        run_rows = outputs.get("pipeline_runs") or []
        signals = f"{logs}\n{schema_text}"

        rules = (
            (
                ("duplicate merge keys", "duplicate key", "duplicate rows"),
                "duplicate_merge_keys",
                "A batch contains repeated transaction keys.",
                "Inspect source duplicates for the affected date, resolve them upstream, then rerun the affected partition.",
            ),
            (
                ("missing column txid", "required column txid", "txid was renamed"),
                "required_txid_missing_or_renamed",
                "The source schema no longer provides the required txid column.",
                "Compare the source contract and restore the txid mapping, or approve a reviewed schema migration before rerunning.",
            ),
            (
                ("fee cast", "fee type", "string to decimal", "type drift"),
                "fee_type_drift_or_silent_cast",
                "The fee input type changed or was coerced without an explicit schema check.",
                "Check the source schema and cast failures; update the explicit schema or mapping only after confirming the contract.",
            ),
            (
                ("late-arriving", "late arriving", "downstream stale", "silver and gold were not rerun"),
                "late_data_left_downstream_stale",
                "A late Bronze update was not propagated to downstream partitions.",
                "Rerun Silver and Gold for the affected date after checking the updated Bronze keys.",
            ),
            (
                ("tiny files", "small files", "many small files", "file_count"),
                "small_file_accumulation",
                "The table has accumulated many small files, increasing read overhead.",
                "Review file counts and sizes, then plan a measured compaction or layout change.",
            ),
            (
                ("unexpected column", "new source column", "added column"),
                "unreviewed_source_schema_addition",
                "The source added a column that is not covered by an explicit Silver schema decision.",
                "Review the new source field against the data contract and update the Silver projection deliberately.",
            ),
            (
                ("txid is null", "null txid", "quarantined txid"),
                "invalid_txid_quarantined",
                "Rows with a null transaction id were quarantined by Silver quality rules.",
                "Inspect the quarantined source records and upstream data quality; do not fill missing txids automatically.",
            ),
        )

        root_cause = "insufficient_evidence"
        suggested_fix = "Review the failed run and collect the missing job or table context before changing data or code."
        confidence = 0.35
        for keywords, category, summary, fix in rules:
            if any(keyword in signals for keyword in keywords):
                root_cause = category
                suggested_fix = fix
                evidence.append(summary)
                confidence = 0.9
                break

        if run_rows:
            row = run_rows[0]
            rows_in = row.get("rows_in")
            rows_out = row.get("rows_out")
            if rows_in is not None and rows_out is not None:
                evidence.append(
                    f"ops.pipeline_runs reports rows_in={rows_in}, rows_out={rows_out}."
                )
        if detail:
            file_count = detail.get("numFiles")
            if file_count is not None:
                evidence.append(f"DESCRIBE DETAIL reports numFiles={file_count}.")
        if schema:
            evidence.append("Yesterday-versus-today schema comparison was collected.")
        if not evidence:
            evidence.append("No diagnostic tools returned usable context.")

        return {
            "root_cause": root_cause,
            "confidence": confidence,
            "evidence": evidence,
            "suggested_fix": suggested_fix,
            "needs_human_decision": True,
        }
