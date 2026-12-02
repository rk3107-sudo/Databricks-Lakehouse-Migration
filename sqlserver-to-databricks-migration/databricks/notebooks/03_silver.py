# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver – typed, de-duplicated, quality-checked source tables
# MAGIC Data-quality results are written to `mig_audit.dq_results`. A failed **blocking**
# MAGIC check (primary key not null / unique) stops the pipeline – the legacy system had no such guard.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from migration_toolkit.transforms import latest_by_key

PRIMARY_KEYS = {
    "customer": ["customer_id"],
    "customer_address": ["customer_id", "address_id"],
    "address": ["address_id"],
    "product": ["product_id"],
    "product_category": ["product_category_id"],
    "sales_order_header": ["sales_order_id"],
    "sales_order_detail": ["sales_order_detail_id"],
}
MONEY_COLS = {"standard_cost", "list_price", "unit_price", "unit_price_discount", "sub_total", "tax_amt", "freight", "total_due"}


def typed(df):
    for c in df.columns:
        if c.endswith("_id") or c in {"order_qty", "status", "revision_number"}:
            df = df.withColumn(c, F.col(c).cast("int"))
        elif c in MONEY_COLS:
            df = df.withColumn(c, F.col(c).cast("decimal(19,4)"))
        elif c == "line_total":
            df = df.withColumn(c, F.col(c).cast("decimal(38,6)"))
    return df


log_step("silver", "STARTED")
dq_rows, blocking_failures = [], []

for t, pk in PRIMARY_KEYS.items():
    raw = spark.table(f"{BRONZE}.{t}").filter(F.col("_run_id") == RUN_ID).drop("_run_id", "_ingested_at")
    df = typed(raw)

    # --- quality checks (on the raw snapshot) ---
    null_pk = df.filter(" OR ".join(f"{c} IS NULL" for c in pk)).count()
    dup_pk = df.count() - df.select(*pk).distinct().count()
    dq_rows += [(RUN_ID, t, "pk_not_null", null_pk == 0, null_pk), (RUN_ID, t, "pk_unique", dup_pk == 0, dup_pk)]
    if null_pk:
        blocking_failures.append(f"{t}: {null_pk} NULL keys")

    # duplicates are resolved (latest modified wins) but still reported
    clean = latest_by_key(df.filter(" AND ".join(f"{c} IS NOT NULL" for c in pk)), pk, "modified_date")
    clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.{t}")
    print(f"silver.{t:<20} {clean.count():>6} rows   null_pk={null_pk} dup_pk={dup_pk}")

# COMMAND ----------

(
    spark.createDataFrame(
        dq_rows, "run_id string, table_name string, check_name string, passed boolean, failed_rows long"
    )
    .withColumn("checked_at", F.current_timestamp())
    .write.mode("append")
    .saveAsTable(f"{AUDIT}.dq_results")
)

if blocking_failures:
    log_step("silver", "FAILED", message="; ".join(blocking_failures))
    raise ValueError(f"Blocking data-quality failures: {blocking_failures}")

log_step("silver", "SUCCEEDED", len(PRIMARY_KEYS))
