"""SCD Type 2 as a single, atomic Delta MERGE (replaces UPDATE + INSERT in T-SQL).

Pattern ("merge-key staging"):
  * changed key  -> 2 staged rows: one that MATCHES (expires the current row)
                    and one with merge_key = NULL (never matches -> inserted)
  * new key      -> 1 staged row, no current version -> inserted
  * unchanged    -> dropped, nothing happens
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration_toolkit.transforms import HIGH_DATE, LOW_DATE


def build_scd2_staging(
    current_dim: DataFrame,
    incoming: DataFrame,
    key: str,
    load_ts: dt.datetime,
    hash_col: str = "row_hash",
) -> DataFrame:
    """Return the staged rows to feed into ``MERGE``.

    ``current_dim`` = the whole dimension (all versions).
    ``incoming``    = cleansed source rows incl. ``hash_col``.
    """
    cur = current_dim.filter("is_current").select(F.col(key).alias("_k"), F.col(hash_col).alias("_cur_hash"))
    hist = current_dim.select(F.col(key).alias("_hk")).distinct()

    base = (
        incoming.join(cur, incoming[key] == cur["_k"], "left")
        .join(hist, incoming[key] == hist["_hk"], "left")
        .withColumn("_has_history", F.col("_hk").isNotNull())
        .withColumn(
            "_change",
            F.when(F.col("_cur_hash").isNull(), F.lit("insert"))
            .when(F.col("_cur_hash") != F.col(hash_col), F.lit("changed"))
            .otherwise(F.lit("unchanged")),
        )
        .filter("_change != 'unchanged'")
        .withColumn(
            "effective_from",
            F.when(F.col("_has_history"), F.lit(load_ts)).otherwise(F.lit(LOW_DATE)).cast("timestamp"),  # R6
        )
        .withColumn("effective_to", F.lit(HIGH_DATE).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .withColumn("load_ts", F.lit(load_ts).cast("timestamp"))
    )

    matching = base.withColumn("merge_key", F.col(key))
    extra_inserts = base.filter("_change = 'changed'").withColumn("merge_key", F.lit(None).cast(incoming.schema[key].dataType))

    return matching.unionByName(extra_inserts).drop("_k", "_cur_hash", "_hk", "_has_history")


def merge_scd2(
    spark: SparkSession,
    target_table: str,
    staged: DataFrame,
    key: str,
    attribute_cols: list[str],
    hash_col: str = "row_hash",
) -> dict:
    """Run the Delta MERGE. Returns operation metrics."""
    staged.createOrReplaceTempView("_scd2_staged")
    cols = [key, *attribute_cols, hash_col, "effective_from", "effective_to", "is_current"]
    col_list = ", ".join(cols)
    val_list = ", ".join(f"s.{c}" for c in cols)
    spark.sql(
        f"""
        MERGE INTO {target_table} AS t
        USING _scd2_staged AS s
          ON t.{key} = s.merge_key AND t.is_current = true
        WHEN MATCHED AND t.{hash_col} <> s.{hash_col} THEN
          UPDATE SET t.effective_to = s.load_ts, t.is_current = false
        WHEN NOT MATCHED THEN
          INSERT ({col_list}) VALUES ({val_list})
        """
    )
    hist = spark.sql(f"DESCRIBE HISTORY {target_table} LIMIT 1").collect()[0]
    return dict(hist["operationMetrics"] or {})
