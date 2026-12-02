"""SQL Server connection helper (pymssql – pure pip install, no ODBC driver needed).

Two modes, chosen automatically:

1. LOCAL (default, no Azure account needed)
   SQL Server 2022 runs as a second container next to your Codespace
   (see .devcontainer/docker-compose.yml). Nothing to configure.

2. AZURE SQL (optional, if you later get Azure for Students)
   Set these Codespaces secrets and the scripts switch to Azure automatically:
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

LOCAL_DEFAULT_PASSWORD = "LocalDev_Passw0rd!"  # only for the throw-away container inside your Codespace
DATABASE = "adventureworks"


def settings(database: str | None = None) -> tuple[dict, str]:
    if os.getenv("AZSQL_SERVER"):
        missing = [v for v in ("AZSQL_DATABASE", "AZSQL_USER", "AZSQL_PASSWORD") if not os.getenv(v)]
        if missing:
            sys.exit(f"AZSQL_SERVER is set but these are missing: {', '.join(missing)}")
        return (
            {
                "server": os.environ["AZSQL_SERVER"],
                "user": os.environ["AZSQL_USER"],
                "password": os.environ["AZSQL_PASSWORD"],
                "database": database or os.environ["AZSQL_DATABASE"],
            },
            "Azure SQL",
        )
    return (
        {
            "server": os.getenv("LOCAL_SQL_SERVER", "localhost"),
            "user": "sa",
            "password": os.getenv("LOCAL_SQL_PASSWORD", LOCAL_DEFAULT_PASSWORD),
            "database": database or DATABASE,
        },
        "local SQL Server container",
    )


def is_local() -> bool:
    return not os.getenv("AZSQL_SERVER")


def connect(database: str | None = None, retries: int = 6, wait_s: int = 15) -> pymssql.Connection:
    cfg, mode = settings(database)
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return pymssql.connect(
                **cfg,
                port=1433,
                tds_version="7.4",
                login_timeout=60,
                autocommit=True,
            )
        except pymssql.Error as exc:
            last_err = exc
            hint = "container may still be starting" if mode.startswith("local") else "database may be resuming"
            print(f"[sql] {mode}: connect attempt {attempt}/{retries} failed – {hint}; retrying in {wait_s}s")
            time.sleep(wait_s)

    if mode.startswith("local"):
        tip = "Is the 'db' container running? Try: F1 -> 'Codespaces: Rebuild Container'."
    else:
        tip = "Check the Azure SQL firewall: add this Codespace's IP (see docs/setup_guide.md)."
    raise SystemExit(f"Could not connect to {mode}: {last_err}\n{tip}")
