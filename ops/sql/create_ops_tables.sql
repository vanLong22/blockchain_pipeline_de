CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id STRING NOT NULL,
    task_name STRING NOT NULL,
    process_date DATE NOT NULL,
    rows_in BIGINT NOT NULL,
    rows_out BIGINT NOT NULL,
    rows_quarantined BIGINT NOT NULL,
    duration_seconds DOUBLE NOT NULL,
    status STRING NOT NULL,
    file_count BIGINT NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS ops.pipeline_alerts (
    alert_id STRING NOT NULL,
    run_id STRING NOT NULL,
    task_name STRING NOT NULL,
    process_date DATE NOT NULL,
    alert_type STRING NOT NULL,
    observed_drop_percent DOUBLE NOT NULL,
    threshold_percent DOUBLE NOT NULL,
    recorded_at TIMESTAMP NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id STRING NOT NULL,
    task_name STRING NOT NULL,
    process_date DATE NOT NULL,
    rule_name STRING NOT NULL,
    table_name STRING NOT NULL,
    failed_rows BIGINT NOT NULL,
    total_rows BIGINT NOT NULL,
    threshold BIGINT NOT NULL,
    passed BOOLEAN NOT NULL,
    severity STRING NOT NULL,
    recorded_at TIMESTAMP NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS ops.quality_results (
    run_id STRING NOT NULL,
    task_name STRING NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    name STRING NOT NULL,
    table_name STRING NOT NULL,
    severity STRING NOT NULL,
    passed BOOLEAN NOT NULL,
    observed STRING NOT NULL,
    expected STRING NOT NULL,
    recorded_at TIMESTAMP NOT NULL
)
USING DELTA;
