# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Reconciliation – legacy `dw` vs migrated `mig_gold`
# MAGIC Surrogate keys and load timestamps differ by design between the two systems, so tables are
# MAGIC compared on **business keys** and **business attributes**. Results → `mig_audit.recon_results`.
# MAGIC The notebook fails (and so does the job) if any check fails.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import Window

from migration_toolkit.reconcile import reconcile_table, results_to_df
from migration_toolkit.transforms import CUSTOMER_TRACKED_COLS


def with_version_no(dim):
    """1, 2, 3 … per customer, ordered by validity – comparable across systems."""
    w = Window.partitionBy("customer_id").orderBy("effective_from")
    return dim.withColumn("version_no", F.row_number().over(w))


def resolved_fact(fact, dim_customer, dim_product):
    """Replace surrogate keys with business keys (+ which customer version was hit)."""
    dc = with_version_no(dim_customer).select("customer_key", "customer_id", "version_no")
    dp = dim_product.select("product_key", "product_id")
    return fact.join(dc, "customer_key").join(dp, "product_key")


def ints(df, cols):
    for c in cols:
        df = df.withColumn(c, F.col(c).cast("bigint"))
    return df


L = {t: spark.table(f"{LEGACY}.{t}") for t in ["dim_customer", "dim_product", "fact_sales_line", "agg_sales_monthly"]}
G = {t: spark.table(f"{GOLD}.{t}") for t in ["dim_customer", "dim_product", "fact_sales_line", "agg_sales_monthly"]}

all_results, all_mismatches = [], {}

# COMMAND ----------

# 1) dim_product
r, mm = reconcile_table(
    "dim_product",
    ints(L["dim_product"], ["product_id"]),
    ints(G["dim_product"], ["product_id"]),
    keys=["product_id"],
    columns=["product_name", "product_number", "color", "category_name", "parent_category_name",
             "standard_cost", "list_price", "is_active"],
    measures=["list_price"],
)
all_results += r; all_mismatches["dim_product"] = mm

# 2) dim_customer – current versions
r, mm = reconcile_table(
    "dim_customer[current]",
    ints(L["dim_customer"].filter("is_current"), ["customer_id"]),
    ints(G["dim_customer"].filter("is_current"), ["customer_id"]),
    keys=["customer_id"],
    columns=CUSTOMER_TRACKED_COLS,
)
all_results += r; all_mismatches["dim_customer"] = mm

# 3) dim_customer – history depth (number of versions per customer)
r, mm = reconcile_table(
    "dim_customer[versions]",
    ints(L["dim_customer"].groupBy("customer_id").agg(F.count("*").alias("n_versions")), ["customer_id"]),
    ints(G["dim_customer"].groupBy("customer_id").agg(F.count("*").alias("n_versions")), ["customer_id"]),
    keys=["customer_id"],
    columns=["n_versions"],
    measures=["n_versions"],
)
all_results += r; all_mismatches["dim_customer_versions"] = mm

# 4) fact_sales_line – on business keys
fact_keys = ["sales_order_id", "sales_order_detail_id"]
r, mm = reconcile_table(
    "fact_sales_line",
    ints(resolved_fact(L["fact_sales_line"], L["dim_customer"], L["dim_product"]), fact_keys),
    ints(resolved_fact(G["fact_sales_line"], G["dim_customer"], G["dim_product"]), fact_keys),
    keys=fact_keys,
    columns=["order_date_key", "customer_id", "version_no", "product_id", "order_qty",
             "unit_price", "unit_price_discount", "line_total"],
    measures=["line_total", "order_qty"],
)
all_results += r; all_mismatches["fact_sales_line"] = mm

# 5) agg_sales_monthly
agg_keys = ["year_month", "parent_category_name", "country_region"]
r, mm = reconcile_table(
    "agg_sales_monthly",
    ints(L["agg_sales_monthly"], ["year_month"]),
    ints(G["agg_sales_monthly"], ["year_month"]),
    keys=agg_keys,
    columns=["order_count", "quantity", "revenue"],
    measures=["revenue", "quantity"],
)
all_results += r; all_mismatches["agg_sales_monthly"] = mm

# COMMAND ----------

res = results_to_df(spark, all_results).withColumn("run_id", F.lit(RUN_ID)).withColumn("checked_at", F.current_timestamp())
res.select("run_id", "table", "check", "passed", "legacy_value", "migrated_value", "details", "checked_at") \
   .write.mode("append").saveAsTable(f"{AUDIT}.recon_results")
display(res.orderBy("table", "check"))

# COMMAND ----------

for name, mm in all_mismatches.items():
    if mm.limit(1).count():
        print(f"--- mismatches in {name} (first 20) ---")
        display(mm.limit(20))

failed = [f"{r.table}.{r.check}" for r in all_results if not r.passed]
log_step("reconciliation", "FAILED" if failed else "SUCCEEDED", len(all_results), "; ".join(failed) or "all checks passed")
if failed:
    raise AssertionError(f"Reconciliation failed: {failed}")
print(f"✅ {len(all_results)} reconciliation checks passed for run {RUN_ID}")
