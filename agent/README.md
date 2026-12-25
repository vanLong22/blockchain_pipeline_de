# Read-only run diagnostics

`DiagnosticAgent` accepts a provider implementing `ReadOnlyDiagnosticTools`.
`DatabricksReadOnlyTools` is the Databricks implementation. The task entrypoint
`agent/run_diagnostic.py` creates it with a Spark session and a Databricks
`WorkspaceClient`. Run the job under a Databricks identity that can view job
runs and read the requested tables. The agent does not accept raw SQL and has
no write, deploy, or merge API.

Each diagnosis makes at most four calls with a default budget of six cost units:

| Operation | Cost units |
|---|---:|
| Fetch failed job logs | 2 |
| Query `ops.pipeline_runs` | 1 |
| `DESCRIBE DETAIL` | 1 |
| Compare yesterday and today schema | 2 |

The provider reads run metadata/output through the Jobs SDK and reads table
data and metadata with Spark. Schema comparison reads the copied raw Parquet
partition for yesterday and today. Tool audit events record operation name,
call number, cost, and success/error type; they do not include log bodies,
query results, or credentials. Databricks task output contains the diagnosis
JSON, not the unredacted source logs.

The returned diagnosis is JSON with `root_cause`, `confidence`, `evidence`,
`suggested_fix`, and `needs_human_decision`. The agent only recommends actions.
The final task in `resources/jobs/daily_pipeline.yml` depends on the six
pipeline tasks and uses `AT_LEAST_ONE_FAILED`, so it only runs after an
upstream failure.

## Databricks setup before deploying

The diagnostic task uses serverless environment version 5 and the serverless
job environment-variable feature. A workspace admin must enable that preview.
Create the workspace secret `btc_lakehouse_prod/diagnostic_client_secret` with
the OAuth client secret for the read-only diagnostic service principal. The
service principal client ID is supplied as the bundle variable
`diagnostic_client_id` (the production deploy workflow reads the GitHub
variable `DATABRICKS_CLIENT_ID`). Grant the identity that runs the job `READ`
on that secret scope.

Grant the diagnostic service principal permission to view this job and its
task runs, and read the `ops.pipeline_runs` table and metadata for the table
being diagnosed. It needs no table write or job-management permissions. The
bundle uses OAuth M2M environment variables; no token or client secret is
stored in the repository. The task prints the redacted diagnosis JSON to its
Databricks task output. It does not create a diagnostic file or table.

## Evaluation

Run the deterministic fixture evaluation from the repository root:

```powershell
python -m agent.eval.run_eval
```

Cases are copied from `docs/reports/experiments_failure.md`; the evaluator
reports classification accuracy, average tool calls, average cost units per
run, and misclassification counts. It does not connect to Databricks.
