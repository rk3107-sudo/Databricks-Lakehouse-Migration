"""PySpark re-implementation of the legacy stored-procedure business rules.

Rule IDs (R1, P2, F3, ...) refer to the comment headers in ``legacy_sql/``.
All input DataFrames use snake_case column names (see ``naming.to_snake``).
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

HIGH_DATE = dt.datetime(9999, 12, 31)
LOW_DATE = dt.datetime(1900, 1, 1)

CUSTOMER_TRACKED_COLS = [
    "full_name",
    "company_name",
    "email_address",
    "sales_person",
    "city",
    "country_region",
]


# --------------------------------------------------------------------------- #
# Generic helpers
# --------------------------------------------------------------------------- #
def row_hash(cols: list[str]) -> Column:
    """R5 – SHA-256 over tracked columns, NULL -> '~', separator '|'.

    Note: the hex value differs from SQL Server's HASHBYTES (UTF-16 vs UTF-8),
    so hashes are only compared *within* one platform, never across.
    """
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols]
    return F.sha2(F.concat_ws("|", *parts), 256)


def latest_by_key(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Keep the most recent row per business key (bronze snapshots may overlap)."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# --------------------------------------------------------------------------- #
# Customer  (dw.usp_Load_DimCustomer)
# --------------------------------------------------------------------------- #
def clean_customer(customer: DataFrame, customer_address: DataFrame, address: DataFrame) -> DataFrame:
    """R1–R5: cleansed customer source set incl. row_hash."""
    ca = customer_address.join(address, "address_id").select(
        "customer_id",
        "address_id",
        "city",
        "country_region",
        F.when(F.col("address_type") == "Main Office", 0).otherwise(1).alias("_prio"),
    )
    w = Window.partitionBy("customer_id").orderBy("_prio", "address_id")  # R4
    main_addr = ca.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").select("customer_id", "city", "country_region")

    out = customer.join(main_addr, "customer_id", "left").select(
        "customer_id",
        F.trim(F.concat_ws(" ", "first_name", "middle_name", "last_name")).alias("full_name"),  # R1
        "company_name",
        F.lower(F.trim("email_address")).alias("email_address"),  # R2
        F.regexp_replace("sales_person", r"(?i)adventure-works\\", "").alias("sales_person"),  # R3
        "city",
        "country_region",
    )
    return out.withColumn("row_hash", row_hash(CUSTOMER_TRACKED_COLS))  # R5


# --------------------------------------------------------------------------- #
# Product  (dw.usp_Load_DimProduct)
# --------------------------------------------------------------------------- #
def clean_product(product: DataFrame, category: DataFrame) -> DataFrame:
    """P1–P3."""
    c = category.select(
        F.col("product_category_id").alias("c_id"),
        F.col("parent_product_category_id").alias("c_parent_id"),
        F.col("name").alias("category_name"),
    )
    pc = category.select(
        F.col("product_category_id").alias("pc_id"),
        F.col("name").alias("parent_name"),
    )
    return (
        product.join(c, product.product_category_id == c.c_id, "left")
        .join(pc, F.col("c_parent_id") == pc.pc_id, "left")
        .select(
            "product_id",
            F.col("name").alias("product_name"),
            "product_number",
            "color",
            "category_name",  # P1
            F.coalesce("parent_name", "category_name").alias("parent_category_name"),  # P2
            F.col("standard_cost").cast("decimal(19,4)").alias("standard_cost"),
            F.col("list_price").cast("decimal(19,4)").alias("list_price"),
            (F.col("sell_end_date").isNull() & F.col("discontinued_date").isNull()).alias("is_active"),  # P3
        )
    )


# --------------------------------------------------------------------------- #
# Date dimension  (dw.usp_Load_DimDate)
# --------------------------------------------------------------------------- #
def build_dim_date(spark: SparkSession, start: str = "2000-01-01", end: str = "2030-12-31") -> DataFrame:
    df = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS date")
    dow = ((F.dayofweek("date") + 5) % 7) + 1  # Spark: Sunday=1  ->  ISO: Monday=1
    return df.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").cast("smallint").alias("year"),
        F.quarter("date").cast("tinyint").alias("quarter"),
        F.month("date").cast("tinyint").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        dow.cast("tinyint").alias("day_of_week"),
        dow.isin(6, 7).alias("is_weekend"),
    )


# --------------------------------------------------------------------------- #
# Fact  (dw.usp_Load_FactSalesLine)
# --------------------------------------------------------------------------- #
def fact_candidates(header: DataFrame, detail: DataFrame, watermark: dt.datetime) -> DataFrame:
    """F1 – order lines whose header or detail changed after the watermark."""
    h = header.select(
        "sales_order_id",
        "order_date",
        "customer_id",
        F.col("modified_date").alias("h_modified"),
    )
    d = detail.select(
        "sales_order_id",
        "sales_order_detail_id",
        "product_id",
        "order_qty",
        "unit_price",
        "unit_price_discount",
        "line_total",
        F.col("modified_date").alias("d_modified"),
    )
    wm = F.lit(watermark).cast("timestamp")
    return (
        d.join(h, "sales_order_id")
        .filter((F.col("h_modified") > wm) | (F.col("d_modified") > wm))
        .withColumn("source_modified_date", F.greatest("h_modified", "d_modified"))
        .drop("h_modified", "d_modified")
    )


def lookup_keys(cand: DataFrame, dim_customer: DataFrame, dim_product: DataFrame) -> DataFrame:
    """F2 – point-in-time customer lookup + product lookup."""
    dc = dim_customer.select(
        F.col("customer_id").alias("dc_customer_id"),
        "customer_key",
        "effective_from",
        "effective_to",
    )
    dp = dim_product.select(F.col("product_id").alias("dp_product_id"), "product_key")
    cond = (cand.customer_id == dc.dc_customer_id) & (cand.order_date >= dc.effective_from) & (cand.order_date < dc.effective_to)
    return (
        cand.join(dc, cond, "left")
        .join(dp, cand.product_id == dp.dp_product_id, "left")
        .withColumn("order_date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
        .drop("dc_customer_id", "dp_product_id", "effective_from", "effective_to")
    )


def split_valid_rejected(keyed: DataFrame) -> tuple[DataFrame, DataFrame]:
    """F3 – returns (valid_rows, rejected_rows_with_reason)."""
    reasons = [
        F.when(F.col("customer_key").isNull(), F.lit("missing customer version")),
        F.when(F.col("product_key").isNull(), F.lit("missing product")),
        F.when(F.col("order_qty") <= 0, F.lit("non-positive quantity")),
        F.when(F.col("unit_price") < 0, F.lit("negative unit price")),
    ]
    with_reason = keyed.withColumn("reject_reason", F.concat_ws("; ", *reasons))
    is_bad = F.col("reject_reason") != ""
    valid = with_reason.filter(~is_bad).drop("reject_reason")
    rejected = with_reason.filter(is_bad).select(
        F.lit("saleslt.sales_order_detail").alias("source_table"),
        F.concat_ws("-", "sales_order_id", "sales_order_detail_id").alias("business_key"),
        F.col("reject_reason").alias("reason"),
    )
    return valid, rejected


# --------------------------------------------------------------------------- #
# Aggregate  (dw.usp_Build_AggSalesMonthly)
# --------------------------------------------------------------------------- #
def build_monthly_agg(fact: DataFrame, dim_product: DataFrame, dim_customer: DataFrame) -> DataFrame:
    """A1–A3."""
    return (
        fact.join(dim_product.select("product_key", "parent_category_name"), "product_key")
        .join(dim_customer.select("customer_key", "country_region"), "customer_key")
        .groupBy(
            (F.col("order_date_key") / 100).cast("int").alias("year_month"),
            F.coalesce("parent_category_name", F.lit("Unknown")).alias("parent_category_name"),
            F.coalesce("country_region", F.lit("Unknown")).alias("country_region"),
        )
        .agg(
            F.countDistinct("sales_order_id").alias("order_count"),
            F.sum(F.col("order_qty").cast("int")).alias("quantity"),
            F.sum("line_total").cast("decimal(38,6)").alias("revenue"),
        )
    )
