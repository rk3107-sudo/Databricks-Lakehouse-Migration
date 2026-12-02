# Setup guide – 100 % in the browser

Nothing is installed on your PC. You need four free accounts:

| Account | Used for | Cost |
|---|---|---|
| GitHub | code, **Codespaces** (cloud VS Code + terminal), Actions CI | free (personal account) |
| Azure for Students | Azure SQL Database (legacy system) | free offer database + student credit |
| Databricks Free Edition | lakehouse, notebooks, jobs, SQL warehouse | free |
| dbt platform – Developer plan | dbt Studio IDE in the browser | free (1 seat) |

Plan ~2–3 evenings for the first full run.

---

## 1. Put the code on GitHub

1. github.com → **New repository** → name `sqlserver-to-databricks-migration`, **Public**, no README → Create.
2. On the empty repo page: **Code → Codespaces → Create codespace on main**. A VS Code opens in the browser.
3. Drag the downloaded `sqlserver-to-databricks-migration.zip` into the Explorer panel on the left.
4. In the Codespace terminal:
   ```bash
   unzip -q sqlserver-to-databricks-migration.zip -d /tmp/x
   cp -r /tmp/x/sqlserver-to-databricks-migration/. .
   rm -rf sqlserver-to-databricks-migration.zip /tmp/x
   git add . && git commit -m "Initial commit: legacy SQL + Databricks migration" && git push
   ```
5. Command palette (`F1`) → **Codespaces: Rebuild Container** – this applies `.devcontainer/` (Python 3.11, Java 17, Azure CLI, Databricks CLI, all pip packages).
6. Check: `pytest -q` → all green.

> Codespaces free quota is counted in core-hours. Use the 2-core machine and **stop the Codespace** when you're done (github.com/codespaces → … → Stop).

## 2. Azure SQL Database (the "legacy" system)

1. Activate **Azure for Students** with your Hochschule e-mail (azure.microsoft.com/free/students). Use the full offer, not "Starter" – the free SQL offer isn't compatible with Starter.
2. Portal → **Create a resource → SQL Database**.
3. On the banner **"Want to try Azure SQL Database for free?" → Apply offer**.
4. Basics
   - Resource group: new `rg-aw-migration`
   - Database name: `adventureworks`
   - Server: **Create new** → unique name, region *Germany West Central* (or West Europe), Authentication **SQL authentication** → admin login + strong password (write them down)
   - **Behavior when free limit reached: Auto-pause the database until next month** (prevents any charge)
5. Networking: **Public endpoint**, *Add current client IP address* = Yes.
6. Additional settings: **Use existing data → Sample** (this creates the AdventureWorksLT schema `SalesLT`).
7. Review + create. Then open the DB → **Query editor** → log in → run `SELECT TOP 5 * FROM SalesLT.Customer;` to confirm.

## 3. Databricks Free Edition

1. Sign up at the Databricks Free Edition page (Google/Microsoft login works).
2. Note the workspace URL from the browser bar, e.g. `https://dbc-1234abcd-5678.cloud.databricks.com` → this is `DATABRICKS_HOST`.
3. Top-right avatar → **Settings → Developer → Access tokens → Generate new token** (lifetime e.g. 90 days) → this is `DATABRICKS_TOKEN`.
4. **Workspace → Create → Git folder** → paste your GitHub repo URL → Create.
5. Open `databricks/notebooks/01_setup` → **Run all** (serverless compute is selected automatically).

> This project does **not** need outbound internet from Databricks: the Codespace *pushes* the data into a Unity Catalog Volume.

## 4. Codespaces secrets

github.com → avatar → **Settings → Codespaces → Secrets → New secret**, give each one access to your repo:

| Secret | Value |
|---|---|
| `AZSQL_SERVER` | `<yourserver>.database.windows.net` |
| `AZSQL_DATABASE` | `adventureworks` |
| `AZSQL_USER` / `AZSQL_PASSWORD` | the SQL admin login from step 2 |
| `DATABRICKS_HOST` / `DATABRICKS_TOKEN` | from step 3 |

Restart the Codespace afterwards so the variables are loaded (`echo $AZSQL_SERVER` to check).

## 5. Open the Azure SQL firewall for the Codespace

The Codespace has a different public IP than your laptop (and it can change after a restart):

```bash
az login --use-device-code          # opens a code you paste into microsoft.com/devicelogin
MYIP=$(curl -s https://ifconfig.me)
az sql server firewall-rule create -g rg-aw-migration -s <yourserver> \
   -n codespace --start-ip-address $MYIP --end-ip-address $MYIP
```
(Or Portal → SQL server → Networking → add the IP manually.)

## 6. Day 1 – initial load

```bash
python scripts/legacy_cli.py deploy      # schemas, tables, 7 stored procedures
python scripts/legacy_cli.py run         # EXEC etl.usp_Run_LegacyDWH
python scripts/legacy_cli.py status      # row counts + job log
python scripts/extract_and_upload.py     # Parquet -> /Volumes/workspace/mig_landing/files/<run_id>/
```

Run the Databricks pipeline – **either**

- **Bundle (CV-worthy, from the Codespace):**
  ```bash
  databricks bundle deploy
  databricks bundle run aw_migration_pipeline
  ```
- **or Jobs UI:** Jobs & Pipelines → Create job → add tasks 02 → 07 from the Git folder (each depending on the previous), job parameters `catalog=workspace`, `run_id=latest` → Run now.

✅ Task `reconciliation` must be green. Look at `mig_audit.recon_results`.

## 7. Day 2 – changes, SCD2 and incremental load

```bash
python scripts/legacy_cli.py simulate    # customer changes, price change, new order, corrected line
python scripts/legacy_cli.py run
python scripts/extract_and_upload.py
databricks bundle run aw_migration_pipeline
```
Now check in Databricks SQL:
```sql
SELECT customer_id, company_name, effective_from, effective_to, is_current
FROM workspace.mig_gold.dim_customer
WHERE customer_id IN (SELECT customer_id FROM workspace.mig_gold.dim_customer GROUP BY 1 HAVING count(*) > 1)
ORDER BY customer_id, effective_from;

SELECT * FROM workspace.mig_audit.job_log ORDER BY logged_at DESC;
```
Reconciliation should still pass – including `dim_customer[versions]`.

> Always keep the order **legacy run → extract → Databricks run**, so both systems see the same snapshots.

## 8. dbt (browser Studio IDE)

1. Sign up for dbt platform (Developer plan, free).
2. New project → connection **Databricks**:
   - Server hostname: your workspace host **without** `https://`
   - HTTP path: Databricks → SQL Warehouses → *Serverless Starter Warehouse* → Connection details
   - Catalog `workspace`, development credentials: token from step 3, schema `mig_dbt`
3. Repository: connect GitHub → your repo. **Project subdirectory: `dbt`**.
4. Open **Studio IDE** and run in the command bar:
   ```
   dbt snapshot
   dbt build
   ```
   After every new extraction (day 2) run both commands again.
5. `assert_agg_matches_legacy` proves the dbt implementation equals the legacy procedure output.

## 9. Showcase

- Databricks → **Dashboards → Create** → datasets on `mig_gold.agg_sales_monthly` (revenue by month & category) and `mig_audit.recon_results` (pass/fail tiles).
- Add screenshots of the green job run, the reconciliation table and the dashboard to `docs/img/` and the README.
- GitHub → Actions: the CI badge turns green after the first push.

## 10. Cost hygiene

- Azure SQL free offer with *auto-pause* cannot charge you. Check **Cost Management** once a week anyway.
- Delete `rg-aw-migration` when you're finished.
- Stop Codespaces after use; delete old ones.
- Never commit tokens/passwords – they live only in Codespaces secrets.
