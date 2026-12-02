# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Setup – schemas, Volume, target tables (idempotent)
# MAGIC Run once before the first upload. Safe to re-run.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

for schema in ["mig_landing", "mig_bronze", "mig_silver", "mig_gold", "mig_legacy", "mig_audit"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {LANDING}.files COMMENT 'Parquet extracts pushed from Azure SQL'")

# COMMAND ----------

# MAGIC %md ## Gold model (mirrors the legacy `dw` schema)

# COMMAND ----------

ddl = {
    f"{GOLD}.dim_customer": """
        customer_key   BIGINT GENERATED ALWAYS AS IDENTITY,
        customer_id    INT NOT NULL,
        full_name      STRING,
        company_name   STRING,
        email_address  STRING,
        sales_person   STRING,
        city           STRING,
        country_region STRING,
        row_hash       STRING NOT NULL,
        effective_from TIMESTAMP NOT NULL,
        effective_to   TIMESTAMP NOT NULL,
        is_current     BOOLEAN NOT NULL""",
    f"{GOLD}.dim_product": """
        product_key          BIGINT GENERATED ALWAYS AS IDENTITY,
        product_id           INT NOT NULL,
        product_name         STRING,
        product_number       STRING,
        color                STRING,
        category_name        STRING,
        parent_category_name STRING,
        standard_cost        DECIMAL(19,4),
        list_price           DECIMAL(19,4),
        is_active            BOOLEAN,
        row_hash             STRING,
        updated_at           TIMESTAMP""",
    f"{GOLD}.fact_sales_line": """
        sales_order_id        INT NOT NULL,
        sales_order_detail_id INT NOT NULL,
        order_date_key        INT,
        customer_key          BIGINT,
        product_key           BIGINT,
        order_qty             INT,
        unit_price            DECIMAL(19,4),
        unit_price_discount   DECIMAL(19,4),
        line_total            DECIMAL(38,6),
        source_modified_date  TIMESTAMP,
        loaded_at             TIMESTAMP""",
    f"{AUDIT}.job_log": """
        run_id STRING, job_name STRING, step_name STRING, status STRING,
        rows_affected BIGINT, message STRING, logged_at TIMESTAMP""",
    f"{AUDIT}.watermark": "table_name STRING, last_modified TIMESTAMP",
    f"{AUDIT}.dq_rejects": "run_id STRING, source_table STRING, business_key STRING, reason STRING, rejected_at TIMESTAMP",
    f"{AUDIT}.dq_results": "run_id STRING, table_name STRING, check_name STRING, passed BOOLEAN, failed_rows BIGINT, checked_at TIMESTAMP",
    f"{AUDIT}.recon_results": """
        run_id STRING, table STRING, check STRING, passed BOOLEAN,
        legacy_value STRING, migrated_value STRING, details STRING, checked_at TIMESTAMP""",
}
for table, cols in ddl.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({cols}) USING DELTA")
    print("ok", table)

spark.sql(f"COMMENT ON TABLE {GOLD}.dim_customer IS 'SCD2 – migrated from dw.usp_Load_DimCustomer'")
spark.sql(f"COMMENT ON TABLE {GOLD}.dim_product IS 'SCD1 – migrated from dw.usp_Load_DimProduct'")
spark.sql(f"COMMENT ON TABLE {GOLD}.fact_sales_line IS 'Incremental – migrated from dw.usp_Load_FactSalesLine'")

# COMMAND ----------

# MAGIC %md
# MAGIC **Reset everything** (only when you want to start over): uncomment and run.

# COMMAND ----------

# for schema in ["mig_bronze", "mig_silver", "mig_gold", "mig_legacy", "mig_audit"]:
#     spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{schema} CASCADE")
