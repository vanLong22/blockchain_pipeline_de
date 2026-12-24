from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, lit, size, when
from pyspark.sql.functions import sum as spark_sum


class DQResult(NamedTuple):
    rule_name: str
    table: str
    failed_rows: int
    total_rows: int
    threshold: int
    passed: bool
    severity: str


def _require_columns(dataframe: DataFrame, columns: tuple[str, ...]) -> None:
    missing = sorted(set(columns) - set(dataframe.columns))
    if missing:
        raise ValueError(f"Missing columns required for DQ check: {missing}")


def _evaluate(
    dataframe: DataFrame,
    rule_name: str,
    table: str,
    failed_condition,
    threshold: int,
    severity: str,
) -> DQResult:
    if threshold < 0:
        raise ValueError("DQ threshold must be non-negative")
    if severity not in {"error", "warn"}:
        raise ValueError("DQ severity must be 'error' or 'warn'")

    summary = dataframe.agg(
        count(lit(1)).alias("total_rows"),
        spark_sum(when(failed_condition, 1).otherwise(0)).alias("failed_rows"),
    ).first()
    total_rows = int(summary["total_rows"] or 0)
    failed_rows = int(summary["failed_rows"] or 0)
    return DQResult(
        rule_name=rule_name,
        table=table,
        failed_rows=failed_rows,
        total_rows=total_rows,
        threshold=threshold,
        passed=failed_rows <= threshold,
        severity=severity,
    )


def check_txid_not_null_or_empty(
    dataframe: DataFrame,
    table: str = "silver.transactions",
    threshold: int = 0,
    severity: str = "error",
) -> DQResult:
    _require_columns(dataframe, ("txid",))
    failed = col("txid").isNull() | (col("txid") == "")
    return _evaluate(
        dataframe, "txid_not_null_or_empty", table, failed, threshold, severity
    )


def check_block_timestamp_not_null(
    dataframe: DataFrame,
    table: str = "silver.transactions",
    threshold: int = 0,
    severity: str = "error",
) -> DQResult:
    _require_columns(dataframe, ("block_timestamp",))
    return _evaluate(
        dataframe,
        "block_timestamp_not_null",
        table,
        col("block_timestamp").isNull(),
        threshold,
        severity,
    )


def check_non_coinbase_fee_nonnegative(
    dataframe: DataFrame,
    table: str = "silver.transactions",
    threshold: int = 0,
    severity: str = "error",
) -> DQResult:
    _require_columns(dataframe, ("is_coinbase", "fee"))
    failed = (col("is_coinbase") == lit(False)) & (col("fee") < 0)
    return _evaluate(
        dataframe,
        "non_coinbase_fee_nonnegative",
        table,
        failed,
        threshold,
        severity,
    )


def check_input_output_counts_match(
    dataframe: DataFrame,
    table: str = "silver.transactions",
    threshold: int = 0,
    severity: str = "error",
) -> DQResult:
    _require_columns(
        dataframe,
        ("input_count", "inputs", "output_count", "outputs"),
    )
    input_mismatch = (
        col("input_count").isNull()
        | col("inputs").isNull()
        | (col("input_count") != size(col("inputs")))
    )
    output_mismatch = (
        col("output_count").isNull()
        | col("outputs").isNull()
        | (col("output_count") != size(col("outputs")))
    )
    return _evaluate(
        dataframe,
        "input_output_counts_match",
        table,
        input_mismatch | output_mismatch,
        threshold,
        severity,
    )


def check_unique_txid_per_date(
    dataframe: DataFrame,
    table: str = "silver.transactions",
    threshold: int = 0,
    severity: str = "error",
) -> DQResult:
    _require_columns(dataframe, ("txid", "date"))
    total_rows = dataframe.count()
    duplicate_groups = (
        dataframe.groupBy("date", "txid")
        .agg(count(lit(1)).alias("_row_count"))
        .where(col("_row_count") > 1)
    )
    failed_rows = int(
        duplicate_groups.agg(
            spark_sum(col("_row_count")).alias("failed_rows")
        ).first()["failed_rows"]
        or 0
    )
    if threshold < 0:
        raise ValueError("DQ threshold must be non-negative")
    if severity not in {"error", "warn"}:
        raise ValueError("DQ severity must be 'error' or 'warn'")
    return DQResult(
        rule_name="unique_txid_per_date",
        table=table,
        failed_rows=failed_rows,
        total_rows=total_rows,
        threshold=threshold,
        passed=failed_rows <= threshold,
        severity=severity,
    )


def check_unique_txid_index(
    dataframe: DataFrame,
    table: str,
    threshold: int = 0,
    severity: str = "error",
) -> DQResult:
    _require_columns(dataframe, ("date", "txid", "index"))
    total_rows = dataframe.count()
    duplicate_groups = (
        dataframe.groupBy("date", "txid", "index")
        .agg(count(lit(1)).alias("_row_count"))
        .where(col("_row_count") > 1)
    )
    failed_rows = int(
        duplicate_groups.agg(
            spark_sum(col("_row_count")).alias("failed_rows")
        ).first()["failed_rows"]
        or 0
    )
    if threshold < 0:
        raise ValueError("DQ threshold must be non-negative")
    if severity not in {"error", "warn"}:
        raise ValueError("DQ severity must be 'error' or 'warn'")
    return DQResult(
        rule_name="unique_txid_index",
        table=table,
        failed_rows=failed_rows,
        total_rows=total_rows,
        threshold=threshold,
        passed=failed_rows <= threshold,
        severity=severity,
    )


def transaction_rules(dataframe: DataFrame) -> list[DQResult]:
    return [
        check_txid_not_null_or_empty(dataframe),
        check_block_timestamp_not_null(dataframe),
        check_non_coinbase_fee_nonnegative(dataframe),
        check_input_output_counts_match(dataframe),
        check_unique_txid_per_date(dataframe),
    ]
