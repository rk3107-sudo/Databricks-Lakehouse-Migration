# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Shared config
# MAGIC Included by every other notebook via `%run ./00_config`.
# MAGIC
# MAGIC * **catalog** – Unity Catalog catalog (Free Edition: `workspace`)
# MAGIC * **run_id** – extraction run folder in the landing Volume, or `latest`

# COMMAND ----------

import datetime as dt
import os
import sys

from pyspark.sql import functions as F  # noqa: F401  (used by notebooks that %run this one)

# Make /src importable (notebooks live in <repo>/databricks/notebooks inside a Git folder)
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if os.path.join(REPO_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(REPO_ROOT, "src"))

spark.conf.set("spark.sql.session.timeZone", "UTC")

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "latest")

CATALOG = dbutils.widgets.get("catalog")
LANDING = f"{CATALOG}.mig_landing"
BRONZE = f"{CATALOG}.mig_bronze"
SILVER = f"{CATALOG}.mig_silver"
GOLD = f"{CATALOG}.mig_gold"
LEGACY = f"{CATALOG}.mig_legacy"
AUDIT = f"{CATALOG}.mig_audit"
VOLUME_ROOT = f"/Volumes/{CATALOG}/mig_landing/files"

SOURCE_TABLES = [
    "customer",
    "customer_address",
    "address",
    "product",
    "product_category",
    "sales_order_header",
    "sales_order_detail",
]
LEGACY_TABLES = ["dim_customer", "dim_product", "fact_sales_line", "agg_sales_monthly", "dq_rejects", "job_log"]


def resolve_run_id() -> str:
    rid = dbutils.widgets.get("run_id").strip()
    if rid and rid != "latest":
        return rid
    runs = sorted(f.name.rstrip("/") for f in dbutils.fs.ls(VOLUME_ROOT) if f.isDir())
    if not runs:
        raise ValueError(f"No extraction runs found in {VOLUME_ROOT} – run scripts/extract_and_upload.py first")
    return runs[-1]


def log_step(step: str, status: str, rows: int | None = None, message: str | None = None) -> None:
    """Same idea as etl.usp_LogStep in the legacy system."""
    spark.createDataFrame(
        [(RUN_ID, "databricks_migration", step, status, rows, message, dt.datetime.now(dt.timezone.utc))],
        "run_id string, job_name string, step_name string, status string, rows_affected long, "
        "message string, logged_at timestamp",
    ).write.mode("append").saveAsTable(f"{AUDIT}.job_log")


# Volumes / schemas may not exist yet on the very first setup run
try:
    RUN_ID = resolve_run_id()
except Exception as exc:  # noqa: BLE001
    RUN_ID = "setup"
    print(f"run_id not resolved yet ({exc})")

print(f"catalog={CATALOG}  run_id={RUN_ID}")
