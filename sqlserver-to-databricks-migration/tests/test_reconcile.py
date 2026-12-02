from decimal import Decimal

from migration_toolkit.reconcile import reconcile_table

SCHEMA = "id int, name string, amount decimal(19,4)"


def test_identical_tables_pass(spark):
    rows = [(1, "a", Decimal("1.5")), (2, None, Decimal("2.0"))]
    legacy = spark.createDataFrame(rows, SCHEMA)
    migrated = spark.createDataFrame(rows, SCHEMA)
    results, mism = reconcile_table("t", legacy, migrated, ["id"], ["name", "amount"], ["amount"])
    assert all(r.passed for r in results), results
    assert mism.count() == 0


def test_detects_missing_extra_and_value_diffs(spark):
    legacy = spark.createDataFrame([(1, "a", Decimal("1.5")), (2, "b", Decimal("2.0")), (3, "c", Decimal("3"))], SCHEMA)
    migrated = spark.createDataFrame([(1, "a", Decimal("1.5")), (2, "B", Decimal("2.5")), (4, "d", Decimal("4"))], SCHEMA)
    results, mism = reconcile_table("t", legacy, migrated, ["id"], ["name", "amount"], ["amount"])
    r = {x.check: x for x in results}

    assert r["row_count"].passed  # 3 vs 3 – counts alone are not enough!
    assert not r["keys"].passed and "missing_in_migrated=1; extra_in_migrated=1" in r["keys"].details
    assert not r["values"].passed and r["values"].migrated_value == "mismatches=2"
    assert not r["sum(amount)"].passed
    assert {row.column for row in mism.collect()} == {"name", "amount"}


def test_numeric_tolerance(spark):
    legacy = spark.createDataFrame([(1, 1.0000001)], "id int, v double")
    migrated = spark.createDataFrame([(1, 1.0000002)], "id int, v double")
    results, _ = reconcile_table("t", legacy, migrated, ["id"], ["v"], tolerance=1e-6)
    assert all(r.passed for r in results)


def test_duplicate_keys_fail(spark):
    legacy = spark.createDataFrame([(1, "a", Decimal("1"))], SCHEMA)
    migrated = spark.createDataFrame([(1, "a", Decimal("1")), (1, "a", Decimal("1"))], SCHEMA)
    results, _ = reconcile_table("t", legacy, migrated, ["id"], ["name"])
    assert not {r.check: r for r in results}["keys"].passed
