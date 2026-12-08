# SQL Server → Databricks Lakehouse Migration (with dbt + automated reconciliation)

![CI](../../../actions/workflows/project2-ci.yml/badge.svg)

A realistic **legacy data-warehouse migration**: a stored-procedure DWH on **Azure SQL Database**
is migrated to a **Databricks lakehouse** (PySpark, Delta Lake, Unity Catalog) and, in parallel, to **dbt** –
and an automated **reconciliation framework** proves both produce exactly the same results.

Built entirely in the browser with free tiers: Azure for Students · Databricks Free Edition · dbt platform Developer · GitHub Codespaces/Actions.

## Architecture

```mermaid
flowchart LR
    subgraph AZ[Azure SQL Database – legacy]
        SRC[(SalesLT source tables)]
        PROCS[[7 stored procedures<br/>SCD1 · SCD2 · incremental · aggregates]]
        DW[(dw.* legacy DWH)]
        SRC --> PROCS --> DW
    end

    subgraph CS[GitHub Codespace]
        EX[extract_and_upload.py<br/>pymssql → Parquet]
    end

    subgraph DBX[Databricks Free Edition – Unity Catalog]
        VOL[/Volume: mig_landing/]
        BR[(mig_bronze<br/>snapshots per run)]
        SI[(mig_silver<br/>typed · deduped · DQ)]
        GO[(mig_gold<br/>star schema)]
        LG[(mig_legacy)]
        RC{{07_reconciliation}}
        AU[(mig_audit<br/>job_log · dq · recon)]
        VOL --> BR --> SI --> GO
        VOL --> LG
        GO --> RC
        LG --> RC --> AU
    end

    subgraph DBT[dbt platform]
        M[(mig_dbt_marts<br/>snapshot + incremental)]
    end

    SRC --> EX
    DW --> EX
    EX -- Files API --> VOL
    SI --> M
    LG -. assert_agg_matches_legacy .-> M
```

## What is migrated

| Legacy procedure | Pattern | Databricks | dbt |
|---|---|---|---|
| `dw.usp_Load_DimCustomer` | SCD Type 2, hash change detection | atomic Delta `MERGE` (merge-key staging) | `dbt snapshot` + `dim_customer` |
| `dw.usp_Load_DimProduct` | SCD Type 1 `MERGE` | Delta `MERGE` on row hash | `dim_product` |
| `dw.usp_Load_FactSalesLine` | watermark incremental, point-in-time lookup, rejects | Delta `MERGE` + `mig_audit.watermark` | incremental model, `merge` strategy |
| `dw.usp_Build_AggSalesMonthly` | truncate & rebuild | atomic overwrite | `agg_sales_monthly` |
| `dw.usp_Load_DimDate`, `etl.usp_LogStep`, `etl.usp_Run_LegacyDWH` | utilities / orchestration | `build_dim_date`, `log_step`, Databricks Job (Asset Bundle) | – |

Rule-by-rule mapping and the legacy weaknesses fixed on the way: **[docs/migration_mapping.md](docs/migration_mapping.md)**.

## Reconciliation

`07_reconciliation` compares legacy vs. migrated tables on **business keys** (surrogate keys differ by design):

- row counts · missing/extra/duplicate keys · column-by-column values (null-safe, numeric tolerance) · measure sums
- SCD2 history depth (`n_versions` per customer) and which customer **version** each fact row hit
- results → `mig_audit.recon_results`; any failure fails the job

## Repository layout

```
legacy_sql/                 T-SQL: schema, 7 procedures, source-change simulation
scripts/                    legacy_cli.py (deploy/run/simulate/status), extract_and_upload.py
src/migration_toolkit/      business rules (transforms), SCD2 merge, reconciliation – pure PySpark
databricks/notebooks/       00_config … 07_reconciliation (serverless, Python)
databricks.yml              Databricks Asset Bundle → serverless job
dbt/                        dbt-databricks project: staging, snapshot, marts, data tests
tests/                      pytest (local Spark) + Delta MERGE integration test
../.github/workflows/project2-ci.yml  ruff · pytest (incl. Delta) · dbt parse · optional bundle deploy
azure-pipelines.yml         same CI for Azure DevOps
```

## Run it

Full browser-only walkthrough: **[docs/setup_guide.md](docs/setup_guide.md)**. Short version:

```bash
python scripts/legacy_cli.py deploy && python scripts/legacy_cli.py run   # legacy DWH
python scripts/extract_and_upload.py                                      # Azure SQL → Volume
databricks bundle deploy && databricks bundle run aw_migration_pipeline   # lakehouse + reconciliation
python scripts/legacy_cli.py simulate && python scripts/legacy_cli.py run # day 2: changes
python scripts/extract_and_upload.py && databricks bundle run aw_migration_pipeline
```

## Results

Two load cycles were run end to end: an **initial load** and a **change cycle** with simulated
source changes (customer attribute updates, price changes, a new order and a corrected order line).

| Metric | Legacy (SQL Server) | Migrated (Databricks) |
|---|---|---|
| Reconciliation checks | – | **21 / 21 passed** |
| Customers (current) | 847 | 847 |
| Customer versions (SCD2) | 852 | 852 |
| Products | 295 | 295 |
| Fact sales lines | 544 | 544 |
| Total revenue | 713,739.38 | 713,739.38 |
| Pipeline runtime | – | 6 serverless tasks, ~4.5 min |

### Databricks job – 6 serverless tasks, all succeeded
![Job graph](results/04_databricks_job_graph_6_tasks.png)

### Reconciliation – legacy vs. migrated, all checks passed
![Reconciliation](results/06_reconciliation_all_checks_passed.png)

### SCD Type 2 – old version closed, new version current
![SCD2 history](results/07_scd2_customer_history.png)

### Pipeline audit log
![Audit log](results/08_pipeline_audit_job_log.png)

<details>
<summary>More screenshots (legacy system, CLI deployment)</summary>

**Legacy nightly batch – T-SQL stored procedures** (SCD2 expiry, SCD1 update, incremental fact load)
![Legacy run](results/01_legacy_simulate_and_nightly_run.png)

**Legacy warehouse status**
![Legacy status](results/02_legacy_dwh_status.png)

**Job run details**
![Job run details](results/03_databricks_job_run_details.png)

**Deployment & run via Databricks Asset Bundles**
![Bundle run](results/05_bundle_run_terminated_success.png)
</details>

**Raw outputs:** [reconciliation_results.csv](results/reconciliation_results.csv) ·
[scd2_customer_history.csv](results/scd2_customer_history.csv) ·
[pipeline_job_log.csv](results/pipeline_job_log.csv)


## Status & next steps
- [x] Legacy stored-procedure DWH on Azure SQL
- [x] Medallion pipeline on Databricks (bronze → silver → gold), SCD1/SCD2, incremental fact load
- [x] Automated reconciliation – 21/21 checks passed across two load cycles
- [x] Deployment with Databricks Asset Bundles
- [ ] dbt implementation (snapshots, incremental models, legacy comparison test)

Azure SQL Database · T-SQL · Python · PySpark · Delta Lake · Unity Catalog (Volumes) · Databricks Jobs & Asset Bundles ·
dbt (snapshots, incremental, tests) · pytest · ruff · GitHub Actions · Azure DevOps Pipelines · GitHub Codespaces
