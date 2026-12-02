# Migration mapping – stored procedure → PySpark → dbt

Every business rule is labelled in the T-SQL comments and implemented twice:
once in PySpark (`src/migration_toolkit`, used by the Databricks job) and once in dbt.

| Rule | Legacy T-SQL | PySpark (Databricks) | dbt | Verified by |
|---|---|---|---|---|
| R1 full name, NULLs skipped | `CONCAT_WS` in `usp_Load_DimCustomer` | `transforms.clean_customer` | `stg_customer` | `test_clean_customer_rules`, recon `dim_customer[current]` |
| R2 e-mail lower/trim | `LOWER(LTRIM(RTRIM()))` | `clean_customer` | `stg_customer` | unit test, recon |
| R3 strip `adventure-works\` | `REPLACE` | `regexp_replace` | `regexp_replace` | unit test, recon |
| R4 main-office address | `OUTER APPLY TOP 1 … ORDER BY` | window `row_number` | window `row_number` | unit test, recon |
| R5 change detection | `HASHBYTES('SHA2_256')` | `transforms.row_hash` | `check_cols` snapshot | `test_row_hash_*` |
| R6 first version from 1900 | `CASE WHEN EXISTS` | `scd2.build_scd2_staging` | `dim_customer.version_no = 1` | `test_scd2*`, recon `dim_customer[versions]` |
| SCD2 expire + insert | `UPDATE` + `INSERT` in a transaction | **one atomic Delta `MERGE`** (merge-key staging) | `dbt snapshot` | `test_scd2_merge_lifecycle` (Delta) |
| P1–P3 product attributes | `MERGE … WHEN MATCHED AND EXISTS(EXCEPT)` | `clean_product` + Delta `MERGE` on hash | `stg_product` / `dim_product` | unit test, recon `dim_product` |
| Date dimension | tally-table CTE | `sequence()` + `explode` | – | `test_dim_date_iso_weekday` |
| F1 watermark candidates | `ModifiedDate > @wm` (header OR detail) | `fact_candidates` | incremental `is_incremental()` | `test_fact_candidates_*` |
| F2 point-in-time customer | range join on Effective dates | `lookup_keys` | range join | `test_point_in_time_*`, recon `version_no` |
| F3 rejects | `INSERT etl.DQ_Rejects` | `split_valid_rejected` → `mig_audit.dq_rejects` | `where` + not_null/relationship tests | unit test |
| F4 upsert | `MERGE` | Delta `MERGE` | `incremental_strategy='merge'` | recon `fact_sales_line` |
| A1–A3 monthly aggregate | `TRUNCATE` + `INSERT … GROUP BY` | `build_monthly_agg` → atomic overwrite | `agg_sales_monthly` | `test_monthly_agg`, `assert_agg_matches_legacy` |
| Step logging | `etl.usp_LogStep` | `log_step()` → `mig_audit.job_log` | dbt run artifacts | – |

## Legacy weaknesses found during the migration (good interview material)

| # | Legacy behaviour | Migrated behaviour |
|---|---|---|
| 1 | SCD2 = temp table + UPDATE + INSERT inside an explicit transaction (correct, but ~60 lines) | single atomic `MERGE` (PySpark) / ~8 lines of YAML (dbt snapshot) |
| 2 | Customers deleted in the source are never expired (R7) | documented; can be added with `WHEN NOT MATCHED BY SOURCE` |
| 3 | Rejected fact rows are never retried (watermark moves past them, F5) | kept 1:1 in PySpark for reconciliation; **dbt** variant retries them |
| 4 | No primary-key checks on source data | blocking PK checks in silver → `mig_audit.dq_results` |
| 5 | Re-running a load can duplicate data if it fails half-way | bronze `replaceWhere` per run → idempotent re-runs |
| 6 | Password hash/salt columns are readable by the ETL user | not extracted at all (data minimisation / GDPR) |
| 7 | Logic only testable against a live DB | rules are pure functions with unit tests + CI |
