"""Extract Azure SQL tables to Parquet and upload them to a Databricks Unity Catalog Volume.

Why this route?  Databricks Free Edition restricts outbound internet, so instead
of Databricks *pulling* from Azure SQL, this Codespace *pushes* files into the
Volume through the Databricks Files API. Nothing touches your own PC.

  python scripts/extract_and_upload.py                # extract + upload
  python scripts/extract_and_upload.py --skip-upload  # only write ./extract/<run_id>/

Environment (Codespaces secrets):
  AZSQL_*            see scripts/azsql.py
  DATABRICKS_HOST    e.g. https://dbc-xxxxxxxx-xxxx.cloud.databricks.com
  DATABRICKS_TOKEN   personal access token (User settings -> Developer)
  DBX_CATALOG        default: workspace
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import pathlib
import sys
import uuid

import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
from azsql import connect  # noqa: E402

from migration_toolkit.naming import to_snake  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parents[1]

# layer -> {table_name_in_lake: SQL}
# Sensitive / binary columns (PasswordHash, PasswordSalt, photos) are deliberately NOT extracted.
TABLES: dict[str, dict[str, str]] = {
    "source": {
        "customer": """SELECT CustomerID, NameStyle, Title, FirstName, MiddleName, LastName, Suffix,
                              CompanyName, SalesPerson, EmailAddress, Phone, ModifiedDate
                       FROM SalesLT.Customer""",
        "customer_address": "SELECT CustomerID, AddressID, AddressType, ModifiedDate FROM SalesLT.CustomerAddress",
        "address": """SELECT AddressID, AddressLine1, AddressLine2, City, StateProvince, CountryRegion,
                             PostalCode, ModifiedDate FROM SalesLT.Address""",
        "product": """SELECT ProductID, Name, ProductNumber, Color, StandardCost, ListPrice, Size, Weight,
                             ProductCategoryID, ProductModelID, SellStartDate, SellEndDate, DiscontinuedDate,
                             ModifiedDate FROM SalesLT.Product""",
        "product_category": "SELECT ProductCategoryID, ParentProductCategoryID, Name, ModifiedDate FROM SalesLT.ProductCategory",
        "sales_order_header": """SELECT SalesOrderID, RevisionNumber, OrderDate, DueDate, ShipDate, Status,
                                        OnlineOrderFlag, SalesOrderNumber, CustomerID, ShipMethod,
                                        SubTotal, TaxAmt, Freight, TotalDue, ModifiedDate
                                 FROM SalesLT.SalesOrderHeader""",
        "sales_order_detail": """SELECT SalesOrderID, SalesOrderDetailID, OrderQty, ProductID, UnitPrice,
                                        UnitPriceDiscount, LineTotal, ModifiedDate
                                 FROM SalesLT.SalesOrderDetail""",
    },
    "legacy": {
        "dim_customer": """SELECT CustomerKey, CustomerID, FullName, CompanyName, EmailAddress, SalesPerson, City,
                                  CountryRegion, EffectiveFrom, EffectiveTo, IsCurrent FROM dw.DimCustomer""",
        "dim_product": "SELECT * FROM dw.DimProduct",
        "fact_sales_line": "SELECT * FROM dw.FactSalesLine",
        "agg_sales_monthly": "SELECT * FROM dw.AggSalesMonthly",
        "dq_rejects": "SELECT RunID, SourceTable, BusinessKey, Reason, RejectedAt FROM etl.DQ_Rejects",
        "job_log": "SELECT * FROM etl.JobLog",
    },
}


def _normalise(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = [to_snake(c) for c in df.columns]
    for c in df.columns:
        s = df[c]
        sample = s.dropna().head(1)
        if sample.empty:
            df[c] = s.astype("string")  # all-NULL column: avoid Parquet NULL type (Delta rejects VOID)
            continue
        v = sample.iloc[0]
        if isinstance(v, uuid.UUID):
            df[c] = s.astype("string")
        elif isinstance(v, (dt.datetime, pd.Timestamp)):
            # Azure SQL stores UTC (GETUTCDATE / SYSUTCDATETIME) -> make it explicit
            df[c] = pd.to_datetime(s).dt.tz_localize("UTC")
    return df


def extract(run_id: str) -> pathlib.Path:
    out_dir = ROOT / "extract" / run_id
    with connect() as conn:
        for layer, tables in TABLES.items():
            (out_dir / layer).mkdir(parents=True, exist_ok=True)
            for name, sql in tables.items():
                df = _normalise(pd.read_sql(sql, conn))
                path = out_dir / layer / f"{name}.parquet"
                df.to_parquet(path, index=False)
                print(f"[extract] {layer}/{name:<20} {len(df):>6} rows -> {path.relative_to(ROOT)}")
    return out_dir


def upload(local_dir: pathlib.Path, run_id: str) -> None:
    from databricks.sdk import WorkspaceClient  # imported lazily so --skip-upload works without auth

    catalog = os.getenv("DBX_CATALOG", "workspace")
    volume_root = f"/Volumes/{catalog}/mig_landing/files/{run_id}"
    w = WorkspaceClient()  # reads DATABRICKS_HOST / DATABRICKS_TOKEN
    for f in sorted(local_dir.rglob("*.parquet")):
        target = f"{volume_root}/{f.relative_to(local_dir).as_posix()}"
        with f.open("rb") as fh:
            w.files.upload(target, fh, overwrite=True)
        print(f"[upload]  {target}")
    print(f"\nDone. In Databricks set the notebook widget run_id = {run_id}  (or leave it on 'latest').")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-upload", action="store_true")
    ap.add_argument("--run-id", default=dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = ap.parse_args()

    out = extract(args.run_id)
    if not args.skip_upload:
        upload(out, args.run_id)
