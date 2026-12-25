"""Entrypoint for the Lakeflow failure-diagnosis task."""

from __future__ import annotations

import argparse
import json
import logging
from datetime import date

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

from agent.databricks_provider import DatabricksReadOnlyTools
from agent.diagnostic import DiagnosticAgent
from agent.tools.read_only import validate_table_name


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--job-run-id", required=True)
    parser.add_argument("--process-date", required=True, type=date.fromisoformat)
    parser.add_argument("--workspace-host", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--table", default="silver.transactions")
    args = parser.parse_args(argv)
    table_name = validate_table_name(args.table)

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    spark = SparkSession.builder.getOrCreate()
    try:
        workspace = WorkspaceClient(host=args.workspace_host)
        tools = DatabricksReadOnlyTools(spark, workspace, args.bucket)
        result = DiagnosticAgent(tools).diagnose(
            args.job_run_id,
            table_name=table_name,
            today=args.process_date,
        )
        print(json.dumps(result, ensure_ascii=False, default=str))
    finally:
        workspace_client = locals().get("workspace")
        if workspace_client is not None:
            workspace_client.close()
    return 0


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise SystemExit(exit_code)
