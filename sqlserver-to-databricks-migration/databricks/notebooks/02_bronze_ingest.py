# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze – land the Parquet extract as Delta
# MAGIC * `mig_bronze.<table>` – **append** one full snapshot per run (`_run_id`), raw but type-normalised
# MAGIC * `mig_legacy.<table>` – **overwrite** with the legacy DWH output of this run (used by reconciliation)

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql.types import DecimalType, NullType


def read_extract(layer: str, table: str):
    df = spark.read.parquet(f"{VOLUME_ROOT}/{RUN_ID}/{layer}/{table}.parquet")
    # pandas/pyarrow infers decimal precision per file -> normalise so appends never break
    for f in df.schema.fields:
        if isinstance(f.dataType, DecimalType):
            df = df.withColumn(f.name, F.col(f.name).cast("decimal(38,6)"))
        elif isinstance(f.dataType, NullType):
            df = df.withColumn(f.name, F.col(f.name).cast("string"))
    return df


log_step("bronze_ingest", "STARTED")

# COMMAND ----------

for t in SOURCE_TABLES:
    df = (
        read_extract("source", t)
        .withColumn("_run_id", F.lit(RUN_ID))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    writer = df.write.format("delta").mode("overwrite").option("mergeSchema", "true").partitionBy("_run_id")
    if spark.catalog.tableExists(f"{BRONZE}.{t}"):
        # idempotent: re-running the same run_id replaces only that snapshot
        writer = writer.option("replaceWhere", f"_run_id = '{RUN_ID}'")
    writer.saveAsTable(f"{BRONZE}.{t}")
    print(f"bronze.{t:<20} {df.count():>6} rows")

# COMMAND ----------

for t in LEGACY_TABLES:
    df = read_extract("legacy", t)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{LEGACY}.{t}")
    print(f"legacy.{t:<20} {df.count():>6} rows")

log_step("bronze_ingest", "SUCCEEDED", len(SOURCE_TABLES) + len(LEGACY_TABLES), "tables landed")
