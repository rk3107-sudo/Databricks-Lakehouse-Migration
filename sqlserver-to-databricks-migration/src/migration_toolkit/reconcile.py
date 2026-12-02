"""Reconciliation framework: prove that the migrated tables equal the legacy ones.

Checks per table:
  1. row_count   – same number of rows
  2. keys        – no business key missing / extra
  3. values      – every compared column equal (null-safe, numeric tolerance)
  4. measures    – column sums equal (cheap "checksum" for numeric columns)
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ByteType, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType

NUMERIC_TYPES = (DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, ByteType)


@dataclass
class CheckResult:
    table: str
    check: str
    passed: bool
    legacy_value: str
    migrated_value: str
    details: str = ""


def _is_numeric(df: DataFrame, col: str) -> bool:
    return isinstance(df.schema[col].dataType, NUMERIC_TYPES)


def check_row_count(table: str, legacy: DataFrame, migrated: DataFrame) -> CheckResult:
    lc, mc = legacy.count(), migrated.count()
    return CheckResult(table, "row_count", lc == mc, str(lc), str(mc))


def check_keys(table: str, legacy: DataFrame, migrated: DataFrame, keys: list[str]) -> CheckResult:
    lk, mk = legacy.select(*keys).distinct(), migrated.select(*keys).distinct()
    missing = lk.exceptAll(mk).count()
    extra = mk.exceptAll(lk).count()
    dup_l = legacy.count() - lk.count()
    dup_m = migrated.count() - mk.count()
    ok = missing == 0 and extra == 0 and dup_l == 0 and dup_m == 0
    return CheckResult(
        table,
        "keys",
        ok,
        f"duplicates={dup_l}",
        f"duplicates={dup_m}",
        f"missing_in_migrated={missing}; extra_in_migrated={extra}",
    )


def value_mismatches(
    legacy: DataFrame,
    migrated: DataFrame,
    keys: list[str],
    columns: list[str],
    tolerance: float = 1e-6,
) -> DataFrame:
    """Return one row per (key, column) whose values differ."""
    l_ = legacy.select(*keys, *[F.col(c).alias(f"l__{c}") for c in columns])
    m_ = migrated.select(*keys, *[F.col(c).alias(f"m__{c}") for c in columns])
    joined = l_.join(m_, keys, "inner")

    diffs = []
    for c in columns:
        lc, mc = F.col(f"l__{c}"), F.col(f"m__{c}")
        if _is_numeric(legacy, c) and _is_numeric(migrated, c):
            equal = (lc.isNull() & mc.isNull()) | (F.abs(lc.cast("double") - mc.cast("double")) <= tolerance)
        else:
            equal = lc.cast("string").eqNullSafe(mc.cast("string"))
        diffs.append(
            joined.filter(~F.coalesce(equal, F.lit(False))).select(
                *keys,
                F.lit(c).alias("column"),
                lc.cast("string").alias("legacy_value"),
                mc.cast("string").alias("migrated_value"),
            )
        )
    out = diffs[0]
    for d in diffs[1:]:
        out = out.unionByName(d)
    return out


def check_values(
    table: str,
    legacy: DataFrame,
    migrated: DataFrame,
    keys: list[str],
    columns: list[str],
    tolerance: float = 1e-6,
) -> tuple[CheckResult, DataFrame]:
    mism = value_mismatches(legacy, migrated, keys, columns, tolerance)
    n = mism.count()
    by_col = ""
    if n:
        by_col = ", ".join(f"{r['column']}={r['count']}" for r in mism.groupBy("column").count().collect())
    return CheckResult(table, "values", n == 0, "-", f"mismatches={n}", by_col), mism


def check_measures(
    table: str, legacy: DataFrame, migrated: DataFrame, measures: list[str], tolerance: float = 1e-4
) -> list[CheckResult]:
    l_sums = legacy.agg(*[F.sum(F.col(m).cast("double")).alias(m) for m in measures]).collect()[0]
    m_sums = migrated.agg(*[F.sum(F.col(m).cast("double")).alias(m) for m in measures]).collect()[0]
    out = []
    for m in measures:
        lv, mv = l_sums[m] or 0.0, m_sums[m] or 0.0
        out.append(CheckResult(table, f"sum({m})", abs(lv - mv) <= tolerance, f"{lv:.6f}", f"{mv:.6f}"))
    return out


def reconcile_table(
    table: str,
    legacy: DataFrame,
    migrated: DataFrame,
    keys: list[str],
    columns: list[str],
    measures: list[str] | None = None,
    tolerance: float = 1e-6,
) -> tuple[list[CheckResult], DataFrame]:
    results = [check_row_count(table, legacy, migrated), check_keys(table, legacy, migrated, keys)]
    val_res, mism = check_values(table, legacy, migrated, keys, columns, tolerance)
    results.append(val_res)
    if measures:
        results.extend(check_measures(table, legacy, migrated, measures))
    return results, mism


def results_to_df(spark: SparkSession, results: list[CheckResult]) -> DataFrame:
    return spark.createDataFrame([asdict(r) for r in results])
