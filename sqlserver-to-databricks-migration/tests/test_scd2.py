import datetime as dt

from migration_toolkit import transforms as T
from migration_toolkit.scd2 import build_scd2_staging

LOAD = dt.datetime(2026, 12, 1, 12, 0, 0)


def test_staging_new_changed_unchanged(spark):
    current = spark.createDataFrame(
        [
            (1, "h1-old", T.LOW_DATE, dt.datetime(2026, 1, 1), False),
            (1, "h1", dt.datetime(2026, 1, 1), T.HIGH_DATE, True),
            (2, "h2", T.LOW_DATE, T.HIGH_DATE, True),
        ],
        "customer_id int, row_hash string, effective_from timestamp, effective_to timestamp, is_current boolean",
    )
    incoming = spark.createDataFrame(
        [(1, "h1-new"), (2, "h2"), (3, "h3")],  # 1 changed, 2 unchanged, 3 new
        "customer_id int, row_hash string",
    )
    staged = build_scd2_staging(current, incoming, "customer_id", LOAD).collect()

    by = {(r.customer_id, r.merge_key): r for r in staged}
    assert len(staged) == 3
    assert (2, 2) not in by  # unchanged dropped
    assert by[(1, 1)]._change == "changed"  # will expire current row
    assert by[(1, None)].effective_from == LOAD  # new version starts at load time
    assert by[(3, 3)].effective_from == T.LOW_DATE  # R6 first version from 1900
    assert all(r.is_current and r.effective_to == T.HIGH_DATE for r in staged)


def test_staging_initial_load(spark):
    empty = spark.createDataFrame(
        [], "customer_id int, row_hash string, effective_from timestamp, effective_to timestamp, is_current boolean"
    )
    incoming = spark.createDataFrame([(1, "a"), (2, "b")], "customer_id int, row_hash string")
    staged = build_scd2_staging(empty, incoming, "customer_id", LOAD).collect()
    assert len(staged) == 2
    assert {r.effective_from for r in staged} == {T.LOW_DATE}
