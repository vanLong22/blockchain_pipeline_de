from collections.abc import Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, lit


def merge_delta_by_keys(
    spark: SparkSession,
    dataframe: DataFrame,
    delta_path: str,
    match_columns: Sequence[str],
    partition_columns: Sequence[str] = (),
) -> None:
    if not match_columns:
        raise ValueError("At least one MERGE key column is required")

    missing_columns = sorted(
        set(match_columns) - set(dataframe.columns)
    )
    if missing_columns:
        raise ValueError(
            f"MERGE key columns are missing from the source: {missing_columns}"
        )

    duplicate_key = (
        dataframe.groupBy(*match_columns)
        .agg(count(lit(1)).alias("_merge_key_count"))
        .where(col("_merge_key_count") > 1)
        .limit(1)
        .first()
    )
    if duplicate_key is not None:
        key_values = {
            column: duplicate_key[column] for column in match_columns
        }
        raise ValueError(
            f"Source contains duplicate MERGE keys: {key_values}"
        )

    if DeltaTable.isDeltaTable(spark, delta_path):
        match_condition = " AND ".join(
            f"target.`{column.replace('`', '``')}` "
            f"<=> source.`{column.replace('`', '``')}`"
            for column in match_columns
        )
        (
            DeltaTable.forPath(spark, delta_path)
            .alias("target")
            .merge(dataframe.alias("source"), match_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        return

    writer = dataframe.write.format("delta").mode("errorifexists")
    if partition_columns:
        writer = writer.partitionBy(*partition_columns)
    writer.save(delta_path)
