# Data Engineering Portfolio – Azure · Databricks · dbt · AI

Hands-on projects built with free tiers (Azure free account, Databricks Free Edition, dbt platform Developer, GitHub Codespaces & Actions).
Each project lives in its own folder on `main`, with its own README, CI workflow and setup guide.

| # | Project | Highlights | Status |
|---|---|---|---|
| 01 | Energy lakehouse – batch + streaming on Azure | ADF, ADLS Gen2, Event Hubs, Databricks medallion, star schema, Terraform | planned |
| 02 | [SQL Server → Databricks migration](02-sqlserver-to-databricks/) | stored procedures → PySpark/Delta + dbt, SCD1/SCD2, incremental loads, automated reconciliation, CI/CD | ![CI](../../actions/workflows/project2-ci.yml/badge.svg) |
| 03 | RAG knowledge gateway with MCP | event-driven ingestion, vector search, MCP server, retrieval quality monitoring | planned |

## Working in this repo

- Open a **Codespace** on `main` – the dev container (Python 3.11, Java 17, Azure CLI, Databricks CLI, dbt) is configured at the repo root.
- Credentials are **Codespaces secrets** (never committed): `AZSQL_*`, `DATABRICKS_HOST`, `DATABRICKS_TOKEN`.
- Each project's CI only runs when files in its folder change.
