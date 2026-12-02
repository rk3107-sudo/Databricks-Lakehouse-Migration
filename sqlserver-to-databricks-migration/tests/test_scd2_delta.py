"""End-to-end SCD2 on a real Delta table (runs in CI with RUN_DELTA_TESTS=1)."""

import datetime as dt

import pytest

from migration_toolkit import transforms as T
from migration_toolkit.scd2 import build_scd2_staging, merge_scd2

pytestmark = pytest.mark.delta

ATTRS = ["full_name", "city"]


def _load(spark, rows, ts):
    incoming = spark.createDataFrame(rows, "customer_id int, full_name string, city string").withColumn(
        "row_hash", T.row_hash(ATTRS)
    )
    staged = build_scd2_staging(spark.table("dim_customer"), incoming, "customer_id", ts)
    return merge_scd2(spark, "dim_customer", staged, "customer_id", ATTRS)


def test_scd2_merge_lifecycle(spark):
    spark.sql("DROP TABLE IF EXISTS dim_customer")
    spark.sql(
        """CREATE TABLE dim_customer (customer_id INT, full_name STRING, city STRING, row_hash STRING,
           effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN) USING DELTA"""
    )
    t1, t2, t3 = dt.datetime(2026, 1, 1), dt.datetime(2026, 2, 1), dt.datetime(2026, 3, 1)

    _load(spark, [(1, "Ann", "Berlin"), (2, "Bob", "Munich")], t1)  # initial
    _load(spark, [(1, "Ann", "Hamburg"), (2, "Bob", "Munich"), (3, "Cem", None)], t2)  # 1 changed, 3 new
    _load(spark, [(1, "Ann", "Hamburg"), (2, "Bob", "Munich"), (3, "Cem", None)], t3)  # re-run: no-op

    rows = spark.sql("SELECT * FROM dim_customer ORDER BY customer_id, effective_from").collect()
    assert len(rows) == 4

    ann_old, ann_new = rows[0], rows[1]
    assert (ann_old.city, ann_old.is_current, ann_old.effective_from, ann_old.effective_to) == ("Berlin", False, T.LOW_DATE, t2)
    assert (ann_new.city, ann_new.is_current, ann_new.effective_from, ann_new.effective_to) == ("Hamburg", True, t2, T.HIGH_DATE)
    assert rows[3].customer_id == 3 and rows[3].effective_from == T.LOW_DATE  # new key -> R6
    assert spark.sql("SELECT count(*) c FROM dim_customer WHERE is_current").collect()[0].c == 3
