# BTC Lakehouse

## 1. Summary

This project builds a reproducible lakehouse pipeline over public Bitcoin transaction Parquet data and produces Gold tables for historical transaction-fee analysis. Its analysis is intended to inform a hypothetical payment or wallet provider; it is an engineering and analytics project, not evidence of a real company use case or a production fee recommendation.

## 2. Business problem

The scenario is **hypothetical**. A payment processor or electronic wallet sends many Bitcoin withdrawals for customers each day and pays a network fee for every transaction. Fees vary with transaction size, construction, and the time a transaction is confirmed in a block. The hypothetical stakeholder wants historical evidence to make four decisions:

| Decision | Question the data can help investigate |
|---|---|
| **D1 — Default fee level** | What historical fee rate could inform a default fee for withdrawals? |
| **D2 — Timing** | Are some UTC hours historically cheaper, and could withdrawals be scheduled for those hours? |
| **D3 — Input consolidation** | How do input count, virtual size, and fee rate relate when considering consolidation of small inputs? |
| **D4 — Output script type** | How do observed fee rates vary by output script type? |

Transaction fees matter because they are a variable network cost. The data can describe historical fee rates and associations, but it cannot establish that a specific operating policy will save money. In particular, the dataset has no mempool broadcast time, so it cannot measure confirmation waiting time or prove that choosing a lower-fee hour causes a particular outcome.

There is **no evidence in this repository of a real company, customer, or deployed business use case**. The stakeholder and decisions above are a hypothetical framing for analysis.

## 3. Data

### Source and copy

The source is public Bitcoin transaction Parquet under:

```text
s3://aws-public-blockchain/v1.0/btc/transactions/date=YYYY-MM-DD/*.snappy.parquet
```

The ingestion task reads the public bucket and copies selected date partitions into the configured destination S3 bucket under the same `v1.0/btc/transactions/` prefix. It also writes a copy manifest in the destination bucket. Bronze, Silver, Gold, and operational data are stored in the destination bucket. The public source is read-only; the project must not write to or delete from it.

### Main columns

| Columns | Use |
|---|---|
| `txid`, `hash`, `date`, `block_number`, `block_hash`, `index` | Transaction identity, partition/date checks, and lineage |
| `block_timestamp` | Block time; converted and analyzed using the repository's UTC convention |
| `fee`, `virtual_size`, `size` | Fee and size analysis; `fee_rate = fee / virtual_size` |
| `input_count`, `inputs` | Input-count analysis and input-level table |
| `output_count`, `outputs`, `outputs.type` | Output-level table and script-type analysis |
| `is_coinbase`, `input_value`, `output_value` | Coinbase handling and transaction value context |
| `last_modified`, `source_file`, `ingested_at` | Source file update time and Bronze ingestion provenance; used to choose a transaction's retained block placement and trace ingestion |

### Caveats and evidence status

| Item | Status | Notes |
|---|---|---|
| `fee`, `input_value`, and `output_value` units | **Verified in the local sample** | Their observed scale and Bitcoin conventions indicate BTC. Silver converts monetary values to decimal. This has not been independently checked against authoritative source documentation. |
| `size` and `virtual_size` units | **Verified in the local sample** | Recorded as bytes; fee rate is reported in BTC/vB. |
| Timestamp timezone | **Partly verified** | Parquet stores `block_timestamp` as `timestamp[ns]` without timezone metadata. The repository applies UTC; in the sampled partition, `date` matched the UTC calendar date for every row. Source timezone semantics remain **unverified**. |
| Coinbase fees | **Verified in the local sample** | All 133 sampled coinbase rows had null `fee`, `input_value`, and `inputs`. Fee-rate metrics exclude coinbase transactions; coinbase share is reported separately. This is a sample observation, not a guarantee for every partition. |
| Nested `inputs` and `outputs` | **Verified in the local sample** | They are arrays of structs. `inputs` was null for the 133 sampled coinbase rows. The pipeline checks array counts and controls row multiplication after explode. |
| `date` and block timestamp consistency | **Verified in the local sample** | All 537,238 sampled rows had `date` matching the UTC date of `block_timestamp`; this is not yet verified across the complete source. |
| `hash` versus `txid` semantics | **Unverified** | The repository notes that they can differ for witness transactions; confirm against source documentation before relying on that interpretation. |

The source contract is experimental and does not promise an SLA. Confirm data licensing before using it outside a learning or research context.

## 4. Architecture

```mermaid
flowchart LR
    A[Public S3<br/>Bitcoin transaction Parquet<br/>read-only] --> B[copy_from_public_bucket]
    B --> C[(Own S3<br/>raw landing partitions + manifest)]
    C --> D[Bronze<br/>Delta transactions]
    D --> E[Silver<br/>typed transactions, inputs, outputs]
    E --> Q[(Silver quarantine)]
    E --> F[Silver quality checks]
    F --> G[Gold<br/>facts, date dimension, metrics]
    G --> H[Gold quality checks]
    D --> O[(Ops tables<br/>runs, DQ results, alerts)]
    F --> O
    H --> O
    B -. failed run .-> I[Read-only diagnostic agent]
    D -. failed run .-> I
    E -. failed run .-> I
    F -. failed run .-> I
    G -. failed run .-> I
    H -. failed run .-> I
    I -->|JSON in task output| J[Databricks run output]
    K[Lakeflow Jobs + Databricks Asset Bundles] -. orchestrate .-> B
    K -. orchestrate .-> D
    K -. orchestrate .-> E
    K -. orchestrate .-> F
    K -. orchestrate .-> G
    K -. orchestrate .-> H
    L[GitHub Actions] -->|PR lint and unit tests| M[CI]
    L -->|manual production workflow| K
```

### Layers

| Layer | Responsibility |
|---|---|
| **Public bucket** | Read-only source of date-partitioned Parquet files. |
| **Own S3 / landing** | Stores copied source objects and manifests. It also hosts the storage paths for managed pipeline data. |
| **Bronze** | Preserves source columns and adds provenance. `bronze.transactions` has grain `(date, txid)` and uses Delta `MERGE`. Rows with the same transaction payload and different block-placement metadata collapse to the row with the latest `last_modified`; conflicting transaction payloads with the same key fail before the merge. |
| **Silver + quarantine** | Applies explicit types, removes selected heavy nested fields, and creates `silver.transactions`, `silver.tx_inputs`, and `silver.tx_outputs`. Invalid rows are recorded in `silver.quarantine` with reasons. |
| **Silver quality check** | Checks Silver rules and records outcomes in operational tables. Error-severity failures fail the task. |
| **Gold** | Builds transaction facts, a date dimension, daily and hourly metrics, and metrics by output script type. |
| **Gold quality check** | Checks grain, reconciliation, fee ranges, completeness, freshness, and day-over-day changes. Error failures fail the task; warning checks are recorded as warnings. |
| **Ops** | Stores pipeline run metrics, DQ results, quality results, and row-drop alerts. The agent can read selected operational data. |
| **Read-only diagnostic agent** | Runs after an upstream task failure, gathers run and table context, and prints a JSON recommendation to its Databricks task output. It has no write or deployment tools. |

### Design decisions

- **Delta vs. Iceberg:** The implemented Bronze, Silver, Gold, and ops write paths use Delta Lake. Iceberg is not implemented; the older architecture note that described the format as undecided is stale for the current code.
- **Partitioning:** Bronze Delta data is partitioned by `date`; Silver and Gold rebuild the affected date partition. A local synthetic benchmark exists, but it is not representative enough to select a production layout from benchmark results alone.
- **Idempotency and MERGE:** Bronze merges on `(date, txid)` and is upsert-only: matching keys update and new keys insert, while absent keys remain. Payload-identical rows are collapsed across block placements using latest `last_modified` and deterministic tie-breakers; conflicting transaction payloads under the same key are rejected.
- **Silver/Gold reruns:** Silver replaces the requested date partition, including quarantine; Gold rebuilds the corresponding date outputs. Re-running a date is intended to avoid duplicate rows. A late Bronze update does not automatically trigger downstream work, so Silver and Gold must be rerun for affected dates.
- **Backfill:** Job parameters `start_date` and `end_date` define an inclusive date range. The scheduled job uses a `date_offset_days` default of `-1`; set the offset to `0` for an explicit historical range so the task does not shift the dates backward.
- **Orchestration and deployment:** Lakeflow Jobs defines the dependency chain and schedule. `databricks.yml` and `resources/jobs/daily_pipeline.yml` define a Databricks Asset Bundle with `dev` and `prod` targets. GitHub Actions runs lint/unit tests on pull requests and has a manually triggered production bundle workflow.
- **Diagnostics:** `diagnose_failure` depends on the six pipeline tasks and uses `AT_LEAST_ONE_FAILED`. If all six succeed, diagnosis is skipped. The agent's JSON is in the Databricks task output; the current implementation does not persist that JSON to a file or table.

## 5. System architecture

This section describes the deployed-code shape as represented in the repository; it does not imply that the production bundle has been deployed.

The Lakeflow Job task order is:

```text
copy_from_public_bucket -> bronze -> silver -> silver_quality_checks
                       -> gold -> gold_quality_checks
```

Each downstream pipeline task depends on the preceding task. The schedule is daily at 02:00 UTC, with schedule pause status controlled by the bundle target. The optional copy stage is controlled by the bundle variable `enable_copy`. When it is disabled, confirm that the requested raw partitions already exist in the destination bucket before starting Bronze.

The job sends failure notifications to its configured alert email. Retries are configured on the public-bucket copy task only. All pipeline tasks use serverless environments; the diagnostic task has a separate serverless environment and OAuth M2M configuration. Workspace secrets and service-principal permissions must be configured outside the repository.

CI runs on pull requests. The production deploy workflow is `workflow_dispatch` and targets the GitHub `prod` environment, where repository administrators can require manual approval. Merging code alone does not run this deploy workflow.

## 6. Data lineage

```text
Public Parquet partition: date=YYYY-MM-DD
  -> copy to own S3 under v1.0/btc/transactions/ and write copy manifest
  -> bronze.transactions: source columns + source_file + ingested_at
       grain (date, txid); identical payloads across placements collapsed; conflicting payloads fail
  -> Silver validation and typed projection
       -> silver.transactions: grain (date, txid)
       -> silver.tx_inputs: grain (txid, index)
       -> silver.tx_outputs: grain (txid, index)
       -> silver.quarantine: rejected records with reason and provenance
  -> Silver quality results in ops
  -> Gold
       -> gold.fact_transactions: grain (date, txid)
       -> gold.dim_date: grain date
       -> gold.metrics_daily: grain date
       -> gold.metrics_hourly: grain (date, hour_utc)
       -> gold.fee_rate_by_script_type: grain (date, script_type)
  -> Gold quality results and pipeline run metrics in ops
```

The key Silver checks include non-null/non-empty `txid`, non-null `block_timestamp`, non-negative non-coinbase fee, and consistency between counts and nested-array lengths. Null values are not automatically converted to zero. The script-type metric removes duplicate `(date, txid, script_type)` pairs before joining so a transaction contributes once per script type.

## 7. Repository structure

```text
.
├── .github/workflows/       GitHub Actions CI and manual production bundle deployment
├── agent/                   Read-only diagnostic agent and deterministic evaluation cases
├── docs/                    Business framing, contracts, metrics, architecture, SQL, and reports
├── experiments/             Local failure-injection and partition-layout experiments
├── ingestion/               Public-bucket-to-destination-S3 copy task
├── ops/                     Run/DQ metric writer and ops table DDL
├── pipelines/               Bronze, Silver, Gold, shared I/O/schema, and task entrypoint
├── resources/jobs/          Lakeflow Job bundle definition
├── sample_data/             Local Parquet sample data
└── tests/                   Unit, quality, idempotency, and backfill tests
```

Important files: `databricks.yml` defines bundle targets and variables; `resources/jobs/daily_pipeline.yml` defines the job; `docs/sql/gold_metrics_examples.sql` contains the D1–D4 queries; `ops/sql/create_ops_tables.sql` creates operational tables. `docs/RUNBOOK.md` currently has no content. `docs/limitations.md` does not exist; limitations are described in this README and `docs/data_contract.md`.

## 9. How to run

### Prerequisites

- Python 3.11 is the version configured for GitHub CI. A compatible Python 3.x, Java runtime, PySpark, and Delta Lake are needed for local Spark work.
- Install dependencies from `requirements.txt`; install `ruff` separately for linting.
- For S3-backed local runs: an AWS destination bucket in `us-east-2`, permission to read the public source and write only to your own bucket, and AWS credentials supplied outside source control.
- For Databricks: workspace access, Databricks CLI authentication, bundle permissions, serverless task support, and the job's external secret/identity permissions. Never put AWS keys, OAuth client secrets, or tokens in this README, YAML, or Git.
- Ops tables must exist in the target catalog before tasks that record run or DQ results execute. Review `ops/sql/create_ops_tables.sql` and apply it through an approved workspace process.

### Configuration without real secrets

The repository currently has no `.env.example`. For local S3 execution, `pipelines/bronze/load_transactions.py` and the ingestion script read `S3_BUCKET` and `AWS_REGION`; AWS credentials may use the standard `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` environment variables. Set these in your shell or an **untracked local `.env`**. Do not commit `.env` or credentials.

The bundle variables include `workspace_host`, `alert_email`, `enable_copy`, `s3_bucket`, `aws_region`, `schedule_pause_status`, `max_fee_rate`, `diagnostic_client_id`, and `row_drop_threshold_percent`. Production deployment also reads GitHub environment variables/secrets in `.github/workflows/deploy.yml`. The diagnostic task references a Databricks secret for its OAuth client secret; configure that secret and permissions in the workspace, never in GitHub variables or this file.

### Local checks and small fixtures

The repository has no supported whole-pipeline local command that reads a checked-in small Parquet sample end to end. Use the Spark unit tests and local experiments as the small-fixture path; they do not access AWS:

```powershell
python -m pip install -r requirements.txt
python -m pytest tests/unit -q
python -m pytest tests/idempotency tests/backfill tests/quality -q
python -m pytest experiments/failure_injection/test_failure_injection.py -q
ruff check .
```

For a local Bronze run against a date already copied to your own S3 (this reads S3 and writes your own bucket, so it is not an offline sample run), configure `S3_BUCKET`, `AWS_REGION`, and credentials, then run:

```powershell
python -m pipelines.bronze.load_transactions --date 2026-12-19
```

### Validate, deploy, and run the Lakeflow job

From the repository root, authenticate the Databricks CLI to the intended workspace, provide required bundle variables through your local secure environment, then:

```powershell
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run --target dev daily_pipeline
```

The current job defaults `start_date` and `end_date` to the job start date, then applies `date_offset_days=-1`; scheduled runs therefore process the prior day. For an explicit range, pass job parameters and set offset to zero:

```powershell
databricks bundle run --target dev --params start_date=2026-12-18,end_date=2026-12-20,date_offset_days=0 daily_pipeline
```

This runs the complete job, including copy when `enable_copy=true`. Check that the date partitions exist in your bucket before setting `enable_copy=false`.

### Production deployment

The checked-in production workflow is manual (`workflow_dispatch`); it validates and deploys the bundle to `prod`. Configure GitHub `prod` environment variables/secrets and any required approval rules before dispatching it. Review the workflow and resolved target values before deployment. This README does not claim that the production bundle is currently deployed.

## 11. Results

Only measured results documented in the repository are included here. They are sample/local results, not production service-level or business outcomes.

### Sample profile

- One local Parquet partition contained **537,238 rows**.
- It contained **133 coinbase rows**; their `fee`, `input_value`, and `inputs` values were null.
- `date` matched the repository's UTC interpretation of `block_timestamp` on **537,238 of 537,238 rows** in that sample.
- `input_count` matched `len(inputs)` on **537,105 rows**; **133** coinbase rows could not be compared because `inputs` was null.
- No negative fee was observed in the sample.

### Local test and experiment results in reports

- `docs/reports/experiments_failure.md` records **6 passed** for an earlier Bronze idempotency/backfill test command and **7 passed** for failure-injection experiments. Its duplicate-row result predates the current block-placement duplicate policy and must be rerun and the report updated before treating it as current evidence.
- `docs/reports/performance_cost.md` records a synthetic local 20,000-row benchmark. Median one-day query time was **822.452 ms** with no partitioning, **721.889 ms** partitioned by date, and **614.340 ms** with liquid clustering by date. The liquid-cluster run also recorded **5.971 s** for `OPTIMIZE`. These figures are specific to the benchmark environment and are not production conclusions.
- `docs/reports/agent_evaluation.md` contains only a heading and no measured results. Agent accuracy and cost results are therefore **TODO** here.
- Business outcomes for D1–D4 and estimated savings have not been reported from a documented Gold dataset: **TODO**.

## 12. Limitations and next steps

- The payment/wallet stakeholder is hypothetical; no real company use case is evidenced.
- The source data is experimental and has no SLA. Data licensing must be confirmed for uses beyond learning/research.
- No mempool broadcast time means confirmation waiting time and causal timing savings cannot be measured. There is no USD price data, so the project does not estimate market value or USD cost.
- Sample profile claims describe one local partition. They do not prove the same constraints for the full public dataset.
- Databricks Free Edition/serverless capabilities, public S3 access, workspace secret setup, and identity permissions may constrain execution. End-to-end production behavior has not been established by local reports.
- Late Bronze changes do not automatically rebuild downstream Silver and Gold partitions; operators must rerun the affected date range.
- There is no BI dashboard and no completed written D1–D4 business report.
- The local synthetic layout benchmark is too small and unlike the real workload to determine a production table layout.
- The diagnostic agent uses deterministic keyword rules, not a general-purpose reasoning model. Its output is advisory, always requires human review, and is currently stored only in task output.
