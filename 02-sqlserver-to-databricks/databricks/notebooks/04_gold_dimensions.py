# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold dimensions
# MAGIC | Legacy procedure | Databricks implementation |
# MAGIC |---|---|
# MAGIC | `dw.usp_Load_DimDate` | `build_dim_date` → overwrite |
# MAGIC | `dw.usp_Load_DimProduct` (MERGE, SCD1) | `clean_product` → Delta `MERGE` on hash |
# MAGIC | `dw.usp_Load_DimCustomer` (UPDATE+INSERT, SCD2) | `clean_customer` → **one atomic** Delta `MERGE` |

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from migration_toolkit import transforms as T
from migration_toolkit.scd2 import build_scd2_staging, merge_scd2

LOAD_TS = dt.datetime.now(dt.timezone.utc)

# COMMAND ----------

# MAGIC %md ## dim_date

# COMMAND ----------

log_step("load_dim_date", "STARTED")
T.build_dim_date(spark).write.format("delta").mode("overwrite").saveAsTable(f"{GOLD}.dim_date")
log_step("load_dim_date", "SUCCEEDED", spark.table(f"{GOLD}.dim_date").count())

# COMMAND ----------

# MAGIC %md ## dim_product (SCD1)

# COMMAND ----------

log_step("load_dim_product", "STARTED")
PRODUCT_ATTRS = ["product_name", "product_number", "color", "category_name", "parent_category_name",
                 "standard_cost", "list_price", "is_active"]

src = (
    T.clean_product(spark.table(f"{SILVER}.product"), spark.table(f"{SILVER}.product_category"))
    .withColumn("row_hash", T.row_hash(PRODUCT_ATTRS))
    .withColumn("updated_at", F.lit(LOAD_TS).cast("timestamp"))
)
src.createOrReplaceTempView("_product_src")

cols = ["product_id", *PRODUCT_ATTRS, "row_hash", "updated_at"]
spark.sql(f"""
    MERGE INTO {GOLD}.dim_product t
    USING _product_src s ON t.product_id = s.product_id
    WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
        {", ".join(f"t.{c} = s.{c}" for c in cols if c != "product_id")}
    WHEN NOT MATCHED THEN INSERT ({", ".join(cols)}) VALUES ({", ".join("s." + c for c in cols)})
""")
m = spark.sql(f"DESCRIBE HISTORY {GOLD}.dim_product LIMIT 1").collect()[0]["operationMetrics"]
log_step("load_dim_product", "SUCCEEDED", int(m.get("numTargetRowsInserted", 0)) + int(m.get("numTargetRowsUpdated", 0)),
         f"inserted={m.get('numTargetRowsInserted')}; updated={m.get('numTargetRowsUpdated')}")
print(m)

# COMMAND ----------

# MAGIC %md ## dim_customer (SCD2)

# COMMAND ----------

log_step("load_dim_customer", "STARTED")
incoming = T.clean_customer(
    spark.table(f"{SILVER}.customer"),
    spark.table(f"{SILVER}.customer_address"),
    spark.table(f"{SILVER}.address"),
)
staged = build_scd2_staging(spark.table(f"{GOLD}.dim_customer"), incoming, "customer_id", LOAD_TS)
staged.groupBy("_change").count().show()

metrics = merge_scd2(spark, f"{GOLD}.dim_customer", staged, "customer_id", T.CUSTOMER_TRACKED_COLS)
log_step("load_dim_customer", "SUCCEEDED", int(metrics.get("numTargetRowsInserted", 0)),
         f"expired={metrics.get('numTargetRowsUpdated')}; inserted={metrics.get('numTargetRowsInserted')}")
print(metrics)
