import pytest

from migration_toolkit.naming import to_snake


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("SalesOrderDetailID", "sales_order_detail_id"),
        ("CustomerID", "customer_id"),
        ("ParentProductCategoryID", "parent_product_category_id"),
        ("ModifiedDate", "modified_date"),
        ("rowguid", "rowguid"),
        ("IsCurrent", "is_current"),
        ("Year Month", "year_month"),
    ],
)
def test_to_snake(raw, expected):
    assert to_snake(raw) == expected
