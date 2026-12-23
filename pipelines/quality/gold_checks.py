import argparse
import json
import logging
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Iterable

from delta.tables import DeltaTable
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


logger = logging.getLogger(__name__)

FACT_TRANSACTIONS_TABLE = "gold.fact_transactions"
DIM_DATE_TABLE = "gold.dim_date"
METRICS_DAILY_TABLE = "gold.metrics_daily"
METRICS_HOURLY_TABLE = "gold.metrics_hourly"
FEE_RATE_BY_SCRIPT_TYPE_TABLE = "gold.fee_rate_by_script_type"
SILVER_TRANSACTIONS_TABLE = "silver.transactions"
QUALITY_RESULTS_TABLE = "ops.quality_results"
QUALITY_TASK_NAME = "gold_quality_checks"

DEFAULT_MAX_FEE_RATE = Decimal("0.00001")
DEFAULT_DEVIATION_THRESHOLD_PERCENT = Decimal("50")

GOLD_TABLE_KEYS = {
    FACT_TRANSACTIONS_TABLE: ("date", "txid"),
    DIM_DATE_TABLE: ("date",),
    METRICS_DAILY_TABLE: ("date",),
    METRICS_HOURLY_TABLE: ("date", "hour_utc"),
    FEE_RATE_BY_SCRIPT_TYPE_TABLE: ("date", "script_type"),
}

FEE_RATE_COLUMNS = {
    FACT_TRANSACTIONS_TABLE: ("fee_rate",),
    METRICS_DAILY_TABLE: (
        "avg_fee_rate_daily",
        "p25_fee_rate_daily",
        "median_fee_rate_daily",
        "p75_fee_rate_daily",
    ),
    METRICS_HOURLY_TABLE: ("fee_rate_by_hour",),
    FEE_RATE_BY_SCRIPT_TYPE_TABLE: ("avg_fee_rate_by_script_type",),
}

QUALITY_RESULTS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), nullable=False),
        StructField("task_name", StringType(), nullable=False),
        StructField("start_date", DateType(), nullable=False),
        StructField("end_date", DateType(), nullable=False),
        StructField("name", StringType(), nullable=False),
        StructField("table_name", StringType(), nullable=False),
        StructField("severity", StringType(), nullable=False),
        StructField("passed", BooleanType(), nullable=False),
        StructField("observed", StringType(), nullable=False),
        StructField("expected", StringType(), nullable=False),
        StructField("recorded_at", TimestampType(), nullable=False),
    ]
)


def _date_range(start_date: date, end_date: date) -> list[date]:
    return [
        start_date + timedelta(days=offset)
        for offset in range((end_date - start_date).days + 1)
    ]


def _result(
    name: str,
    table: str,
    severity: str,
    passed: bool,
    observed: object,
    expected: object,
) -> dict[str, object]:
    return {
        "name": name,
        "table": table,
        "severity": severity,
        "passed": passed,
        "observed": observed,
        "expected": expected,
    }


def _require_columns(
    dataframe: DataFrame,
    columns: Iterable[str],
    table: str,
) -> None:
    missing = sorted(set(columns) - set(dataframe.columns))
    if missing:
        raise ValueError(
            f"{table} is missing columns required for quality checks: {missing}"
        )


def _in_range(dataframe: DataFrame, start_date: date, end_date: date) -> DataFrame:
    return dataframe.where(
        F.col("date").between(F.lit(start_date), F.lit(end_date))
    )


def check_not_null_grain_keys(
    dataframe: DataFrame,
    table: str,
    keys: tuple[str, ...],
) -> dict[str, object]:
    _require_columns(dataframe, keys, table)
    null_key_condition = F.lit(False)
    for key in keys:
        null_key_condition = null_key_condition | F.col(key).isNull()

    null_rows = dataframe.where(null_key_condition).count()
    return _result(
        "not_null_grain_keys",
        table,
        "error",
        null_rows == 0,
        {"rows_with_null_key": null_rows},
        {"rows_with_null_key": 0},
    )


def check_unique_grain_keys(
    dataframe: DataFrame,
    table: str,
    keys: tuple[str, ...],
) -> dict[str, object]:
    _require_columns(dataframe, keys, table)
    duplicates = (
        dataframe.groupBy(*keys)
        .agg(F.count(F.lit(1)).alias("_row_count"))
        .where(F.col("_row_count") > 1)
    )
    summary = duplicates.agg(
        F.count(F.lit(1)).alias("duplicate_groups"),
        F.sum(F.col("_row_count") - 1).alias("duplicate_rows"),
    ).first()
    duplicate_groups = int(summary["duplicate_groups"] or 0)
    duplicate_rows = int(summary["duplicate_rows"] or 0)
    return _result(
        "unique_grain_keys",
        table,
        "error",
        duplicate_groups == 0,
        {
            "duplicate_groups": duplicate_groups,
            "duplicate_rows": duplicate_rows,
        },
        {"duplicate_groups": 0, "duplicate_rows": 0},
    )


def check_gold_silver_reconciliation(
    silver_transactions: DataFrame,
    fact_transactions: DataFrame,
) -> list[dict[str, object]]:
    required = ("date", "txid", "is_coinbase", "fee")
    _require_columns(silver_transactions, required, SILVER_TRANSACTIONS_TABLE)
    _require_columns(fact_transactions, required, FACT_TRANSACTIONS_TABLE)

    silver = silver_transactions.where(F.col("is_coinbase") == F.lit(False))
    fact = fact_transactions.where(F.col("is_coinbase") == F.lit(False))
    silver_summary = silver.agg(
        F.count(F.lit(1)).alias("transaction_count"),
        F.sum(F.col("fee")).alias("total_fee"),
    ).first()
    gold_summary = fact.agg(
        F.count(F.lit(1)).alias("transaction_count"),
        F.sum(F.col("fee")).alias("total_fee"),
    ).first()

    silver_count = int(silver_summary["transaction_count"])
    gold_count = int(gold_summary["transaction_count"])
    silver_fee = silver_summary["total_fee"]
    gold_fee = gold_summary["total_fee"]
    fee_matches = silver_fee == gold_fee

    return [
        _result(
            "silver_gold_non_coinbase_transaction_count",
            FACT_TRANSACTIONS_TABLE,
            "error",
            silver_count == gold_count,
            {"silver": silver_count, "gold": gold_count},
            {"silver_equals_gold": True},
        ),
        _result(
            "silver_gold_non_coinbase_total_fee",
            FACT_TRANSACTIONS_TABLE,
            "error",
            fee_matches,
            {"silver": silver_fee, "gold": gold_fee},
            {"silver_equals_gold": True},
        ),
    ]


def check_non_negative_fees(
    fact_transactions: DataFrame,
) -> dict[str, object]:
    _require_columns(
        fact_transactions,
        ("is_coinbase", "fee"),
        FACT_TRANSACTIONS_TABLE,
    )
    negative_rows = fact_transactions.where(
        (F.col("is_coinbase") == F.lit(False)) & (F.col("fee") < 0)
    ).count()
    return _result(
        "non_negative_non_coinbase_fees",
        FACT_TRANSACTIONS_TABLE,
        "error",
        negative_rows == 0,
        {"negative_fee_rows": negative_rows},
        {"negative_fee_rows": 0},
    )


def check_fee_rate_ranges(
    fee_rate_tables: dict[str, DataFrame],
    max_fee_rate: Decimal,
) -> list[dict[str, object]]:
    if max_fee_rate <= 0:
        raise ValueError("max_fee_rate must be positive")

    results = []
    for table, columns in FEE_RATE_COLUMNS.items():
        dataframe = fee_rate_tables[table]
        _require_columns(dataframe, columns, table)
        invalid_condition = F.lit(False)
        for column in columns:
            value = F.col(column)
            invalid_condition = invalid_condition | (
                value.isNotNull()
                & (
                    (value < F.lit(0))
                    | (value > F.lit(str(max_fee_rate)).cast("decimal(28,16)"))
                )
            )
        invalid_rows = dataframe.where(invalid_condition).count()
        results.append(
            _result(
                "fee_rate_plausible_range",
                table,
                "error",
                invalid_rows == 0,
                {"rows_outside_range": invalid_rows},
                {"minimum": "0", "maximum": str(max_fee_rate), "unit": "BTC/vB"},
            )
        )
    return results


def check_daily_completeness(
    metrics_daily: DataFrame,
    start_date: date,
    end_date: date,
) -> dict[str, object]:
    _require_columns(metrics_daily, ("date",), METRICS_DAILY_TABLE)
    expected_dates = _date_range(start_date, end_date)
    present_dates = {
        row["date"]
        for row in _in_range(metrics_daily, start_date, end_date)
        .select("date")
        .distinct()
        .collect()
    }
    missing_dates = sorted(set(expected_dates) - present_dates)
    return _result(
        "date_range_completeness",
        METRICS_DAILY_TABLE,
        "error",
        not missing_dates,
        {"missing_dates": [value.isoformat() for value in missing_dates]},
        {"dates": [value.isoformat() for value in expected_dates]},
    )


def check_hourly_completeness(
    metrics_hourly: DataFrame,
    start_date: date,
    end_date: date,
) -> dict[str, object]:
    _require_columns(
        metrics_hourly,
        ("date", "hour_utc"),
        METRICS_HOURLY_TABLE,
    )
    actual_hours: dict[date, set[int | None]] = {}
    rows = (
        _in_range(metrics_hourly, start_date, end_date)
        .select("date", "hour_utc")
        .distinct()
        .collect()
    )
    for row in rows:
        hour = row["hour_utc"]
        actual_hours.setdefault(row["date"], set()).add(
            int(hour) if hour is not None else None
        )

    expected_hours = set(range(24))
    missing_hours = {
        day.isoformat(): sorted(
            expected_hours - (actual_hours.get(day, set()) - {None})
        )
        for day in _date_range(start_date, end_date)
        if expected_hours - (actual_hours.get(day, set()) - {None})
    }
    invalid_hours = {
        day.isoformat(): sorted(
            str(hour)
            for hour in hours
            if hour is None or hour < 0 or hour > 23
        )
        for day, hours in actual_hours.items()
        if any(hour is None or hour < 0 or hour > 23 for hour in hours)
    }
    passed = not missing_hours and not invalid_hours
    return _result(
        "24_hours_per_day",
        METRICS_HOURLY_TABLE,
        "error",
        passed,
        {
            "missing_hours_by_date": missing_hours,
            "invalid_hours_by_date": invalid_hours,
        },
        {"hours_per_date": 24, "valid_hour_range": [0, 23]},
    )


def check_freshness(
    fact_transactions: DataFrame,
    end_date: date,
) -> dict[str, object]:
    _require_columns(fact_transactions, ("date",), FACT_TRANSACTIONS_TABLE)
    latest_date = fact_transactions.agg(F.max("date").alias("latest_date")).first()[
        "latest_date"
    ]
    passed = latest_date == end_date
    return _result(
        "gold_freshness",
        FACT_TRANSACTIONS_TABLE,
        "error",
        passed,
        {"latest_gold_date": latest_date.isoformat() if latest_date else None},
        {"latest_gold_date": end_date.isoformat()},
    )


def _as_decimal(value: object) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _percent_change(previous: object, current: object) -> Decimal | None:
    previous_value = _as_decimal(previous)
    current_value = _as_decimal(current)
    if previous_value == 0:
        return Decimal(0) if current_value == 0 else None
    return abs(current_value - previous_value) * Decimal(100) / abs(previous_value)


def check_day_over_day_deviation(
    fact_transactions: DataFrame,
    start_date: date,
    end_date: date,
    threshold_percent: Decimal,
) -> list[dict[str, object]]:
    if threshold_percent < 0:
        raise ValueError("threshold_percent must be non-negative")
    _require_columns(
        fact_transactions,
        ("date", "is_coinbase", "fee"),
        FACT_TRANSACTIONS_TABLE,
    )
    baseline_start = start_date - timedelta(days=1)
    daily = (
        fact_transactions.where(
            F.col("date").between(F.lit(baseline_start), F.lit(end_date))
            & (F.col("is_coinbase") == F.lit(False))
        )
        .groupBy("date")
        .agg(
            F.count(F.lit(1)).alias("transaction_count"),
            F.sum("fee").alias("total_fee"),
        )
    )
    daily_values = {
        row["date"]: {
            "transaction_count": int(row["transaction_count"]),
            "total_fee": row["total_fee"],
        }
        for row in daily.collect()
    }

    comparisons: dict[str, list[dict[str, object]]] = {
        "non_coinbase_total_fee": [],
        "non_coinbase_transaction_count": [],
    }
    for current_date in _date_range(start_date, end_date):
        previous_date = current_date - timedelta(days=1)
        previous = daily_values.get(previous_date)
        current = daily_values.get(current_date)
        for metric, field in (
            ("non_coinbase_total_fee", "total_fee"),
            ("non_coinbase_transaction_count", "transaction_count"),
        ):
            entry: dict[str, object] = {
                "date": current_date.isoformat(),
                "previous_date": previous_date.isoformat(),
            }
            if previous is None or current is None:
                entry.update(
                    {
                        "status": "not_comparable",
                        "reason": (
                            "previous_day_missing"
                            if previous is None
                            else "current_day_missing"
                        ),
                    }
                )
            elif previous[field] is None or current[field] is None:
                entry.update(
                    {
                        "status": "not_comparable",
                        "reason": f"{field}_is_null",
                    }
                )
            else:
                previous_value = previous[field]
                current_value = current[field]
                change = _percent_change(previous_value, current_value)
                entry.update(
                    {
                        "status": "compared",
                        "previous": previous_value,
                        "current": current_value,
                        "absolute_change_percent": change,
                        "exceeded_threshold": (
                            change is None or change > threshold_percent
                        ),
                    }
                )
            comparisons[metric].append(entry)

    results = []
    for metric, values in comparisons.items():
        exceeded = [
            value
            for value in values
            if value.get("status") == "not_comparable"
            or value.get("exceeded_threshold") is True
        ]
        results.append(
            _result(
                f"day_over_day_{metric}",
                FACT_TRANSACTIONS_TABLE,
                "warn",
                not exceeded,
                {"comparisons": values, "exceeded_dates": len(exceeded)},
                {"absolute_change_percent_at_most": str(threshold_percent)},
            )
        )
    return results


def _json_value(value: object) -> str:
    return json.dumps(value, default=str, sort_keys=True)


def write_quality_results(
    spark: SparkSession,
    run_id: str,
    start_date: date,
    end_date: date,
    results: list[dict[str, object]],
) -> None:
    if not results:
        return
    if not spark.catalog.tableExists(QUALITY_RESULTS_TABLE):
        raise RuntimeError(
            f"Required ops table is missing: {QUALITY_RESULTS_TABLE}. "
            "Review and run ops/sql/create_ops_tables.sql before this task."
        )

    recorded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (
            run_id,
            QUALITY_TASK_NAME,
            start_date,
            end_date,
            str(result["name"]),
            str(result["table"]),
            str(result["severity"]),
            bool(result["passed"]),
            _json_value(result["observed"]),
            _json_value(result["expected"]),
            recorded_at,
        )
        for result in results
    ]
    source = spark.createDataFrame(rows, QUALITY_RESULTS_SCHEMA)
    target = DeltaTable.forName(spark, QUALITY_RESULTS_TABLE)
    (
        target.alias("target")
        .merge(
            source.alias("source"),
            "target.run_id = source.run_id "
            "AND target.name = source.name "
            "AND target.table_name = source.table_name",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _apply_severity_policy(results: list[dict[str, object]]) -> None:
    for result in results:
        if result["passed"]:
            continue
        message = (
            f"Gold quality check failed: {result['name']} "
            f"table={result['table']} observed={result['observed']} "
            f"expected={result['expected']}"
        )
        if result["severity"] == "warn":
            logger.warning(message)
        else:
            logger.error(message)

    failed_errors = [
        result
        for result in results
        if not result["passed"] and result["severity"] == "error"
    ]
    if failed_errors:
        failed_names = ", ".join(
            str(result["name"]) for result in failed_errors
        )
        raise RuntimeError(f"Gold quality error checks failed: {failed_names}")


def run_gold_quality_checks(
    spark: SparkSession,
    start_date: date,
    end_date: date,
    max_fee_rate: Decimal = DEFAULT_MAX_FEE_RATE,
    deviation_threshold_percent: Decimal = DEFAULT_DEVIATION_THRESHOLD_PERCENT,
    run_id: str | None = None,
) -> list[dict[str, object]]:
    if end_date < start_date:
        raise ValueError("end_date must not be earlier than start_date")
    if max_fee_rate <= 0:
        raise ValueError("max_fee_rate must be positive")
    if deviation_threshold_percent < 0:
        raise ValueError("deviation_threshold_percent must be non-negative")

    run_id = run_id or str(uuid.uuid4())
    source_tables = {
        table: spark.table(table)
        for table in GOLD_TABLE_KEYS
    }
    tables = {
        table: _in_range(dataframe, start_date, end_date)
        for table, dataframe in source_tables.items()
    }
    silver = _in_range(
        spark.table(SILVER_TRANSACTIONS_TABLE),
        start_date,
        end_date,
    )
    results: list[dict[str, object]] = []

    for table, keys in GOLD_TABLE_KEYS.items():
        key_rows = source_tables[table].where(
            F.col("date").isNull()
            | F.col("date").between(F.lit(start_date), F.lit(end_date))
        )
        results.extend(
            [
                check_not_null_grain_keys(key_rows, table, keys),
                check_unique_grain_keys(tables[table], table, keys),
            ]
        )

    fact_transactions = tables[FACT_TRANSACTIONS_TABLE]
    results.extend(
        check_gold_silver_reconciliation(silver, fact_transactions)
    )
    results.append(check_non_negative_fees(fact_transactions))
    results.extend(check_fee_rate_ranges(tables, max_fee_rate))
    results.extend(
        [
            check_daily_completeness(
                tables[METRICS_DAILY_TABLE],
                start_date,
                end_date,
            ),
            check_hourly_completeness(
                tables[METRICS_HOURLY_TABLE],
                start_date,
                end_date,
            ),
            check_freshness(fact_transactions, end_date),
        ]
    )
    results.extend(
        check_day_over_day_deviation(
            _in_range(
                spark.table(FACT_TRANSACTIONS_TABLE),
                start_date - timedelta(days=1),
                end_date,
            ),
            start_date,
            end_date,
            deviation_threshold_percent,
        )
    )

    write_quality_results(spark, run_id, start_date, end_date, results)
    _apply_severity_policy(results)
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Gold data quality checks for a date range"
    )
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    parser.add_argument(
        "--max-fee-rate",
        type=Decimal,
        default=DEFAULT_MAX_FEE_RATE,
        help="Maximum fee rate in BTC/vB (default: 0.00001)",
    )
    parser.add_argument(
        "--deviation-threshold-percent",
        type=Decimal,
        default=DEFAULT_DEVIATION_THRESHOLD_PERCENT,
        help="Warn when day-over-day absolute change exceeds this percent",
    )
    parser.add_argument(
        "--run-id",
        help="Stable idempotency key; reuse it when retrying the same run",
    )
    args = parser.parse_args(argv)

    load_dotenv()
    region = os.getenv("AWS_REGION", "").strip()
    if not region:
        parser.error("AWS_REGION is required")

    from pipelines.bronze.load_transactions import _build_spark_session

    spark = _build_spark_session(region)
    try:
        results = run_gold_quality_checks(
            spark,
            args.start_date,
            args.end_date,
            max_fee_rate=args.max_fee_rate,
            deviation_threshold_percent=args.deviation_threshold_percent,
            run_id=args.run_id,
        )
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
