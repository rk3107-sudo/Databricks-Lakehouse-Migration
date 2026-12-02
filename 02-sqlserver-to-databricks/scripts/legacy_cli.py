"""Manage the legacy SQL Server side from a Codespace terminal.

  python scripts/legacy_cli.py deploy     # create schemas, tables, procedures
  python scripts/legacy_cli.py run        # EXEC etl.usp_Run_LegacyDWH  (nightly batch)
  python scripts/legacy_cli.py simulate   # apply a day of source changes
  python scripts/legacy_cli.py status     # row counts + last job log

Everything here can also be done by pasting the .sql files into the
Azure Portal Query editor – this CLI just makes it repeatable.
"""

from __future__ import annotations

import argparse
import pathlib
import re

from azsql import connect

ROOT = pathlib.Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "legacy_sql"
GO = re.compile(r"^\s*GO\s*;?\s*$", re.IGNORECASE | re.MULTILINE)


def _batches(sql: str) -> list[str]:
    return [b.strip() for b in GO.split(sql) if b.strip()]


def _print_rows(cur) -> None:
    if cur.description:
        cols = [c[0] for c in cur.description]
        print(" | ".join(cols))
        for row in cur.fetchall():
            print(" | ".join("" if v is None else str(v) for v in row))


def deploy() -> None:
    files = sorted(p for p in SQL_DIR.glob("0*.sql") if "simulate" not in p.name)
    with connect() as conn, conn.cursor() as cur:
        for f in files:
            for batch in _batches(f.read_text(encoding="utf-8")):
                cur.execute(batch)
            print(f"[deploy] {f.name} OK")


def run() -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("EXEC etl.usp_Run_LegacyDWH")
        _print_rows(cur)


def simulate() -> None:
    sql = (SQL_DIR / "08_simulate_source_changes.sql").read_text(encoding="utf-8")
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
        _print_rows(cur)


def status() -> None:
    q = """
    SELECT 'dw.DimCustomer' t, COUNT(*) n FROM dw.DimCustomer UNION ALL
    SELECT 'dw.DimCustomer (current)', COUNT(*) FROM dw.DimCustomer WHERE IsCurrent = 1 UNION ALL
    SELECT 'dw.DimProduct', COUNT(*) FROM dw.DimProduct UNION ALL
    SELECT 'dw.FactSalesLine', COUNT(*) FROM dw.FactSalesLine UNION ALL
    SELECT 'dw.AggSalesMonthly', COUNT(*) FROM dw.AggSalesMonthly UNION ALL
    SELECT 'etl.DQ_Rejects', COUNT(*) FROM etl.DQ_Rejects
    """
    with connect() as conn, conn.cursor() as cur:
        cur.execute(q)
        _print_rows(cur)
        print()
        cur.execute("SELECT TOP 8 LoggedAt, StepName, Status, RowsAffected, Message FROM etl.JobLog ORDER BY LogID DESC")
        _print_rows(cur)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["deploy", "run", "simulate", "status"])
    {"deploy": deploy, "run": run, "simulate": simulate, "status": status}[ap.parse_args().command]()
