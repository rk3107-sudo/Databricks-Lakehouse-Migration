import datetime as dt
from decimal import Decimal

from migration_toolkit import transforms as T

TS = dt.datetime


# ----------------------------------------------------------------- customer
def _customer_inputs(spark):
    customer = spark.createDataFrame(
        [
            (1, "Orlando", "N.", "Gee", "A Bike Store", "  Orlando0@Adventure-Works.com ", "adventure-works\\pamela0"),
            (2, "Keith", None, "Harris", "Progressive Sports", "keith0@adventure-works.com", "adventure-works\\david8"),
            (3, "Donna", None, "Carreras", None, None, None),
        ],
        "customer_id int, first_name string, middle_name string, last_name string, company_name string, "
        "email_address string, sales_person string",
    )
    customer_address = spark.createDataFrame(
        [(1, 10, "Shipping"), (1, 11, "Main Office"), (2, 20, "Shipping"), (2, 21, "Shipping")],
        "customer_id int, address_id int, address_type string",
    )
    address = spark.createDataFrame(
        [(10, "Bothell", "United States"), (11, "Toronto", "Canada"), (20, "Berlin", "Germany"), (21, "Munich", "Germany")],
        "address_id int, city string, country_region string",
    )
    return customer, customer_address, address


def test_clean_customer_rules(spark):
    out = {r.customer_id: r for r in T.clean_customer(*_customer_inputs(spark)).collect()}

    assert out[1].full_name == "Orlando N. Gee"  # R1
    assert out[2].full_name == "Keith Harris"  # R1 – NULL middle name skipped
    assert out[1].email_address == "orlando0@adventure-works.com"  # R2
    assert out[1].sales_person == "pamela0"  # R3
    assert out[1].city == "Toronto"  # R4 – Main Office wins
    assert out[2].city == "Berlin"  # R4 – lowest address_id otherwise
    assert out[3].city is None and out[3].sales_person is None  # no address -> NULL


def test_row_hash_is_null_safe_and_change_sensitive(spark):
    df = spark.createDataFrame([("a", None), ("a", None), ("a", "x"), (None, "a")], "c1 string, c2 string").withColumn(
        "h", T.row_hash(["c1", "c2"])
    )
    h = [r.h for r in df.collect()]
    assert h[0] == h[1]
    assert h[0] != h[2]
    assert h[0] != h[3]  # column position matters
    assert len(h[0]) == 64


# ----------------------------------------------------------------- product
def test_clean_product_rules(spark):
    product = spark.createDataFrame(
        [
            (1, "Road Frame", "FR-1", "Red", 5, Decimal("100.0"), Decimal("200.0"), None, None),
            (2, "Old Helmet", "HL-1", None, 9, Decimal("10.0"), Decimal("30.0"), TS(2007, 1, 1), None),
        ],
        "product_id int, name string, product_number string, color string, product_category_id int, "
        "standard_cost decimal(19,4), list_price decimal(19,4), sell_end_date timestamp, discontinued_date timestamp",
    )
    category = spark.createDataFrame(
        [(1, None, "Components"), (5, 1, "Road Frames"), (9, None, "Accessories")],
        "product_category_id int, parent_product_category_id int, name string",
    )
    out = {r.product_id: r for r in T.clean_product(product, category).collect()}
    assert out[1].category_name == "Road Frames" and out[1].parent_category_name == "Components"  # P1/P2
    assert out[2].parent_category_name == "Accessories"  # P2 fallback
    assert out[1].is_active is True and out[2].is_active is False  # P3


# ----------------------------------------------------------------- date
def test_dim_date_iso_weekday(spark):
    rows = {r.date_key: r for r in T.build_dim_date(spark, "2026-11-30", "2026-12-06").collect()}
    assert rows[20261130].day_of_week == 1  # Monday
    assert rows[20261206].day_of_week == 7 and rows[20261206].is_weekend
    assert rows[20261201].month_name == "December" and rows[20261201].quarter == 4


# ----------------------------------------------------------------- fact
def _fact_inputs(spark):
    header = spark.createDataFrame(
        [(100, TS(2008, 6, 1), 1, TS(2008, 6, 8)), (101, TS(2026, 12, 1), 2, TS(2026, 12, 1))],
        "sales_order_id int, order_date timestamp, customer_id int, modified_date timestamp",
    )
    detail = spark.createDataFrame(
        [
            (100, 1, 1, 2, Decimal("10"), Decimal("0"), Decimal("20"), TS(2008, 6, 8)),
            (100, 2, 2, 1, Decimal("5"), Decimal("0"), Decimal("5"), TS(2026, 12, 1)),  # corrected line
            (101, 3, 1, 1, Decimal("10"), Decimal("0"), Decimal("10"), TS(2026, 12, 1)),
            (101, 4, 99, 1, Decimal("10"), Decimal("0"), Decimal("10"), TS(2026, 12, 1)),  # unknown product
        ],
        "sales_order_id int, sales_order_detail_id int, product_id int, order_qty smallint, unit_price decimal(19,4), "
        "unit_price_discount decimal(19,4), line_total decimal(38,6), modified_date timestamp",
    )
    return header, detail


def test_fact_candidates_respects_watermark(spark):
    header, detail = _fact_inputs(spark)
    all_rows = T.fact_candidates(header, detail, T.LOW_DATE)
    assert all_rows.count() == 4
    incr = T.fact_candidates(header, detail, TS(2020, 1, 1))
    assert sorted(r.sales_order_detail_id for r in incr.collect()) == [2, 3, 4]  # F1 header OR detail


def test_point_in_time_lookup_and_rejects(spark):
    header, detail = _fact_inputs(spark)
    dim_customer = spark.createDataFrame(
        [
            (1, 1, T.LOW_DATE, TS(2026, 11, 1)),
            (2, 1, TS(2026, 11, 1), T.HIGH_DATE),
            (3, 2, T.LOW_DATE, T.HIGH_DATE),
        ],
        "customer_key int, customer_id int, effective_from timestamp, effective_to timestamp",
    )
    dim_product = spark.createDataFrame([(10, 1), (20, 2)], "product_key int, product_id int")

    keyed = T.lookup_keys(T.fact_candidates(header, detail, T.LOW_DATE), dim_customer, dim_product)
    valid, rejected = T.split_valid_rejected(keyed)

    v = {r.sales_order_detail_id: r for r in valid.collect()}
    assert v[1].customer_key == 1  # 2008 order -> old version (F2)
    assert v[3].customer_key == 3
    assert v[1].order_date_key == 20080601
    rej = rejected.collect()
    assert len(rej) == 1 and rej[0].business_key == "101-4" and rej[0].reason == "missing product"  # F3


def test_monthly_agg(spark):
    fact = spark.createDataFrame(
        [(1, 20080601, 1, 10, 2, Decimal("20")), (1, 20080601, 1, 20, 1, Decimal("5")), (2, 20080615, 2, 10, 1, Decimal("7"))],
        "sales_order_id int, order_date_key int, customer_key int, product_key int, order_qty smallint, line_total decimal(38,6)",
    )
    dim_product = spark.createDataFrame([(10, "Bikes"), (20, None)], "product_key int, parent_category_name string")
    dim_customer = spark.createDataFrame([(1, "Germany"), (2, "Germany")], "customer_key int, country_region string")
    out = {(r.parent_category_name): r for r in T.build_monthly_agg(fact, dim_product, dim_customer).collect()}
    assert out["Bikes"].year_month == 200806
    assert out["Bikes"].order_count == 2 and out["Bikes"].quantity == 3 and out["Bikes"].revenue == Decimal("27")
    assert out["Unknown"].revenue == Decimal("5")  # A1 unknown category
