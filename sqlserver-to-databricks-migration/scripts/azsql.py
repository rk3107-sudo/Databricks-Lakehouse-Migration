"""Tiny Azure SQL helper (pymssql – pure pip install, no ODBC driver needed).

Credentials come from environment variables, which you set as
GitHub Codespaces secrets (Settings -> Codespaces -> Secrets):
  AZSQL_SERVER    e.g. myserver.database.windows.net
  AZSQL_DATABASE  e.g. adventureworks
  AZSQL_USER
  AZSQL_PASSWORD
"""

from __future__ import annotations

import os
import sys
import time

import pymssql


def connect(retries: int = 6, wait_s: int = 20) -> pymssql.Connection:
    missing = [v for v in ("AZSQL_SERVER", "AZSQL_DATABASE", "AZSQL_USER", "AZSQL_PASSWORD") if not os.getenv(v)]
    if missing:
        sys.exit(f"Missing environment variables: {', '.join(missing)} (see docs/setup_guide.md)")

    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return pymssql.connect(
                server=os.environ["AZSQL_SERVER"],
                user=os.environ["AZSQL_USER"],
                password=os.environ["AZSQL_PASSWORD"],
                database=os.environ["AZSQL_DATABASE"],
                port=1433,
                tds_version="7.4",
                login_timeout=60,
                autocommit=True,
            )
        except pymssql.Error as exc:  # free-offer DBs auto-pause; first connect wakes them up
            last_err = exc
            print(f"[azsql] connect attempt {attempt}/{retries} failed ({exc}); database may be resuming – retrying in {wait_s}s")
            time.sleep(wait_s)
    raise SystemExit(
        f"Could not connect to Azure SQL: {last_err}\n"
        "Check the server firewall: add this Codespace's IP (see docs/setup_guide.md)."
    )
