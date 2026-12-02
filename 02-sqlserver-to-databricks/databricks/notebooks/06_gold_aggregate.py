# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Gold aggregate – monthly sales
# MAGIC Migrated from `dw.usp_Build_AggSalesMonthly` (TRUNCATE + INSERT → atomic Delta overwrite).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from migration_toolkit import transforms as T

log_step("build_agg_sales_monthly", "STARTED")
agg = T.build_monthly_agg(
    spark.table(f"{GOLD}.fact_sales_line"),
    spark.table(f"{GOLD}.dim_product"),
    spark.table(f"{GOLD}.dim_customer"),
)
agg.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.agg_sales_monthly")
n = spark.table(f"{GOLD}.agg_sales_monthly").count()
log_step("build_agg_sales_monthly", "SUCCEEDED", n)

display(spark.table(f"{GOLD}.agg_sales_monthly").orderBy("year_month", "parent_category_name"))
