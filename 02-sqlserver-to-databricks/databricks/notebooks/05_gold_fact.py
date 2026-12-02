# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Gold fact – incremental load with watermark
# MAGIC Migrated from `dw.usp_Load_FactSalesLine` (rules F1–F5).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from migration_toolkit import transforms as T

LOAD_TS = dt.datetime.now(dt.timezone.utc)
log_step("load_fact_sales_line", "STARTED")

wm_row = spark.table(f"{AUDIT}.watermark").filter("table_name = 'fact_sales_line'").collect()
watermark = wm_row[0]["last_modified"] if wm_row else T.LOW_DATE
print("watermark from:", watermark)

# COMMAND ----------

cand = T.fact_candidates(spark.table(f"{SILVER}.sales_order_header"), spark.table(f"{SILVER}.sales_order_detail"), watermark)  # F1
new_wm = cand.agg(F.max("source_modified_date")).collect()[0][0]  # F5

keyed = T.lookup_keys(cand, spark.table(f"{GOLD}.dim_customer"), spark.table(f"{GOLD}.dim_product"))  # F2
valid, rejected = T.split_valid_rejected(keyed)  # F3

n_rej = rejected.count()
if n_rej:
    (rejected.withColumn("run_id", F.lit(RUN_ID)).withColumn("rejected_at", F.current_timestamp())
     .select("run_id", "source_table", "business_key", "reason", "rejected_at")
     .write.mode("append").saveAsTable(f"{AUDIT}.dq_rejects"))

# COMMAND ----------

# F4 – upsert
(valid.withColumn("loaded_at", F.lit(LOAD_TS).cast("timestamp"))
      .withColumn("order_qty", F.col("order_qty").cast("int"))
      .createOrReplaceTempView("_fact_src"))

cols = ["sales_order_id", "sales_order_detail_id", "order_date_key", "customer_key", "product_key", "order_qty",
        "unit_price", "unit_price_discount", "line_total", "source_modified_date", "loaded_at"]
spark.sql(f"""
    MERGE INTO {GOLD}.fact_sales_line t
    USING _fact_src s
      ON t.sales_order_id = s.sales_order_id AND t.sales_order_detail_id = s.sales_order_detail_id
    WHEN MATCHED THEN UPDATE SET {", ".join(f"t.{c} = s.{c}" for c in cols[2:])}
    WHEN NOT MATCHED THEN INSERT ({", ".join(cols)}) VALUES ({", ".join("s." + c for c in cols)})
""")
m = spark.sql(f"DESCRIBE HISTORY {GOLD}.fact_sales_line LIMIT 1").collect()[0]["operationMetrics"]

# F5 – move watermark (only if something was read)
if new_wm is not None:
    spark.createDataFrame([("fact_sales_line", new_wm)], "table_name string, last_modified timestamp") \
        .createOrReplaceTempView("_wm")
    spark.sql(f"""
        MERGE INTO {AUDIT}.watermark t USING _wm s ON t.table_name = s.table_name
        WHEN MATCHED THEN UPDATE SET t.last_modified = s.last_modified
        WHEN NOT MATCHED THEN INSERT *
    """)

msg = (f"watermark_from={watermark}; inserted={m.get('numTargetRowsInserted')}; "
       f"updated={m.get('numTargetRowsUpdated')}; rejected={n_rej}")
log_step("load_fact_sales_line", "SUCCEEDED", int(m.get("numTargetRowsInserted", 0)) + int(m.get("numTargetRowsUpdated", 0)), msg)
print(msg)
