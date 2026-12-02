"""Column-name helpers shared by the extractor and the notebooks."""

from __future__ import annotations

import re

_CAMEL_1 = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_2 = re.compile(r"([a-z0-9])([A-Z])")


def to_snake(name: str) -> str:
    """Convert SQL Server PascalCase names to snake_case.

    >>> to_snake("SalesOrderDetailID")
    'sales_order_detail_id'
    >>> to_snake("rowguid")
    'rowguid'
    """
    s = _CAMEL_1.sub(r"\1_\2", name)
    s = _CAMEL_2.sub(r"\1_\2", s)
    s = re.sub(r"[^0-9a-zA-Z]+", "_", s)
    return s.strip("_").lower()
