# Session 4 — From Raw to Trusted

**Modernize Your Pipelines with Lakeflow & Declarative Pipelines · 15 December 2026 · 45 minutes · Presented in Hebrew**

[← All sessions](../../README.md#sessions) · [← Session 3](../03-genie/README.md) · [Next: Unity Catalog & Governance →](../05-governance/README.md)

Every evening each Bakehouse store reports, per product, how many units it **baked**, **sold** and **wasted**. Sometimes it re-sends a **corrected** report for an earlier day, or **voids** one. In this session you upload these raw CSV files to a Unity Catalog volume, ingest them with **Auto Loader**, and build one **Lakeflow Spark Declarative Pipeline** (formerly DLT): bronze → silver → gold, with automatic data quality checks, corrections handled by **AUTO CDC**, and a schedule with **Lakeflow Jobs**. *"Lakeflow Connect offers connectors to ingest data from local files, popular enterprise applications, databases, cloud storage, message buses, and more"* ([ingestion overview](https://docs.databricks.com/aws/en/ingestion/overview)); for real source systems you would use one of its managed connectors (for example Salesforce or SQL Server).

No Python coding knowledge is needed, and no prior pipeline experience. The whole session is clicks in the Databricks UI plus one SQL file you paste; basic SQL helps. Use your own Free Edition workspace. All data is synthetic.

**You already have** the catalog `workspace` with the schemas `bronze`, `silver` and `gold` from Session 2. Today's tables go into those schemas next to Session 2's tables, under new names, and never change them.

## Before the workshop: get the files

1. Sign in to your [Free Edition workspace](https://www.databricks.com/learn/free-edition).
2. Download the three data files below: open each file, click **Download raw file**, and save it in one folder. Do not open or change them.
3. Download notebook 03, the job's alert task, the same way, then in Databricks click **Workspace → Import → File** and import it.
4. Open the pipeline file below and keep the tab open. In the session you copy its text with **Copy raw file**.
5. Optional: the dashboard file (you import and publish it in checklist step 9; without it the job has one task less) and the **optional notebook 02** (explore and verify, job steps in detail, homework). The session does not need them.

| What | File | How to get it |
|---|---|---|
| Data, days 1–2 | [`data/inventory_batch_1.csv`](data/inventory_batch_1.csv) | open → **Download raw file** |
| Data, days 3–4 + corrections | [`data/inventory_batch_2.csv`](data/inventory_batch_2.csv) | open → **Download raw file** |
| Data, the live drop | [`data/inventory_batch_3.csv`](data/inventory_batch_3.csv) | open → **Download raw file** |
| Notebook 03, the job's alert task | [`03_Waste_Alert.sql`](03_Waste_Alert.sql) | open → **Download raw file** → import |
| Pipeline (copy, no download) | [`pipeline/inventory_pipeline.sql`](pipeline/inventory_pipeline.sql) | open → **Copy raw file** in the session |
| Verification queries (copy, no download) | [`queries/session4_queries.sql`](queries/session4_queries.sql) | open → **Copy raw file** → paste in the SQL editor |
| Dashboard (optional) | [`04_lakeflow_waste_dashboard.lvdash.json`](04_lakeflow_waste_dashboard.lvdash.json) | open → **Download raw file** → import |
| Optional: notebook 02 | [`02_Explore_Schedule_and_Homework.sql`](02_Explore_Schedule_and_Homework.sql) | open → **Download raw file** → import |

## Values you will need

| What | Value |
|---|---|
| Catalog | `workspace` |
| Schemas (from Session 2) | `bronze`, `silver`, `gold` |
| Volume (type **Managed**), in `workspace` → `bronze` | `lakeflow_raw` |
| Volume path | `/Volumes/workspace/bronze/lakeflow_raw/` |
| Files for the first run / the live drop | `inventory_batch_1.csv` + `inventory_batch_2.csv` / `inventory_batch_3.csv` |
| Pipeline name | `lakeflow_inventory` (with [Genie Code](#genie-code-optional): `lakeflow_inventory_genie`) |
| Pipeline default catalog / default schema | `workspace` / `silver` |
| Pipeline parameter (**Settings → Parameters**): key / value | `source_path` / `/Volumes/workspace/bronze/lakeflow_raw/` |
| Job name | `lakeflow_inventory_job` |
| Task 1 · type **Pipeline** | `run_pipeline` → pipeline `lakeflow_inventory` (or `lakeflow_inventory_genie` if you used Genie Code) |
| Task 2 · type **Notebook** · Serverless | `waste_alert` → your imported `03_Waste_Alert` · parameter `threshold` = `7.0` |
| Task 3 · type **If/else condition** | `check_alerts`: `{{tasks.waste_alert.values.alert_count}}` `>` `0` |
| Task 4 · type **Dashboard** (optional) | `refresh_dashboard` → dashboard `04_lakeflow_waste_dashboard` · *Serverless Starter Warehouse* · depends on `check_alerts (true)` |
| Job trigger: **File arrival**, storage location | `/Volumes/workspace/bronze/lakeflow_raw/` |

Other catalog name? Replace `workspace` in these values (and for the optional dashboard, choose your catalog in each dataset's **catalog** drop-down on its **Data** tab, then **Publish**).

## During the session: the checklist

Everything here is done in the UI. Copy each value from the table above.

1. **Check your schemas.** Click **Catalog** in the left sidebar → `workspace`: you see `bronze`, `silver` and `gold`. (Missing one? **Catalog** → `workspace` → **Create** → **Schema**, name it, **Create**.)
2. **Create the volume.** **Catalog** → `workspace` → `bronze` → **Create** → **Volume**. Name `lakeflow_raw`, type **Managed volume** → **Create**.
3. **Upload the first two files.** **+ New → Add or upload data → Upload files to a volume** → `workspace` › `bronze` › `lakeflow_raw` → drag in `inventory_batch_1.csv` and `inventory_batch_2.csv` → **Upload**. Keep `inventory_batch_3.csv` for step 10. Put only these CSV files in the volume: the pipeline reads every file in it.
4. **Create the pipeline.** **+ New → ETL pipeline**. Name `lakeflow_inventory`, default catalog `workspace`, default schema `silver`. Choose **Start with an empty file**, language **SQL**. Build exactly **one** pipeline (Free Edition allows one of each type).
5. **Paste the code.** In the GitHub tab of `pipeline/inventory_pipeline.sql`, click **Copy raw file**, and paste it into the empty file. Change nothing in it. (The presenter builds the same pipeline live with Genie Code; to try that instead, see [Genie Code (optional)](#genie-code-optional) below. Pick one option only.)
6. **Add the parameter.** **Settings → Parameters → Edit** → key `source_path`, value `/Volumes/workspace/bronze/lakeflow_raw/` → **Save**. Use **Parameters**, not **Configuration**: the file reads it as `:source_path`.
7. **Dry run**, then **Run pipeline**. The first serverless start can take a few minutes.
8. **See what you can trust**, in the pipeline graph:
   - Row counts on the nodes: **1160** into `bronze.inventory`, **1156** in `silver.inventory`.
   - Click `silver.inventory` → **Data quality** tab: `counts_add_up` **2** failed, the other five rules **1** each.
   - Click `gold.waste_by_store_day` → **Data quality** tab: `complete_store_day` **4** failed (store-days without all 6 products), `plausible_waste_rate` **0**.
   - To check with SQL, as the presenter does: open [`queries/session4_queries.sql`](queries/session4_queries.sql) in the SQL editor (or **Copy raw file** and paste it), and run Q1, Q1b, Q2 and Q3. Each query shows its expected result.
9. **Build the job.** Only if you use the optional dashboard, first:
   - Open the **SQL editor** (left sidebar), paste this and click **Run**. It creates the empty alert log the dashboard reads; the job's `waste_alert` task (notebook 03) uses exactly the same statement, so nothing changes when it runs.

     ```sql
     CREATE TABLE IF NOT EXISTS workspace.gold.waste_alerts (
       alert_time     TIMESTAMP COMMENT 'When the alert task ran.',
       threshold_pct  DOUBLE    COMMENT 'The threshold used in that run, in percent.',
       report_date    DATE,
       franchiseID    BIGINT,
       store_name     STRING,
       city           STRING,
       country        STRING,
       baked_units    BIGINT,
       wasted_units   BIGINT,
       waste_rate_pct DOUBLE
     )
     COMMENT 'Added in Session 4. Store-days whose waste rate was above the alert threshold, one set of rows per alert run. Written by 03_Waste_Alert, not by the pipeline.';
     ```
   - Import `04_lakeflow_waste_dashboard.lvdash.json` (**Workspace → Import → File**), open it, choose the *Serverless Starter Warehouse*, and click **Publish** (a job can only refresh a published dashboard).

   Then **Jobs & Pipelines → Create → Job**, name `lakeflow_inventory_job`, then add the four tasks from the table, in order, each depending on the one before (`refresh_dashboard` on `check_alerts (true)`; skip it if you did not import the dashboard). On `run_pipeline` leave *Full refresh* off. In `check_alerts`, type `{{tasks.waste_alert.values.alert_count}}` exactly (the UI does not suggest task value names). Then **Add trigger → File arrival** on the volume path, and under **Job notifications** add your email for **Failure**.
10. **The live drop.** Upload `inventory_batch_3.csv` to the same volume (as in step 3), then click **Run now** on the job right away (the file-arrival trigger would also start it, but its first check can take a few minutes). Do not also click **Run pipeline**: let the job run it. No job? Then click **Run pipeline**.
11. **Watch it decide.** In the job run: `waste_alert` finds **2** store-days above 7.0 % (Chiba Chews 26 Nov **7.7 %**, Golden Crumbs 24 Nov **7.1 %**), `check_alerts` is **true**, `refresh_dashboard` runs. The pipeline graph shows **291** new rows into bronze, only the new file. `gold.waste_by_store_day` now has **3** incomplete store-days, not 4: batch 3 re-sent the report that silver had dropped. Its **Data quality** tab shows `complete_store_day` **3** when the view is recomputed in full; if this update refreshed it incrementally, the tab may count only the store-days that changed.

**If the pipeline run fails:** *Found the unbound parameter: source_path*: step 6 is missing, or it went into **Configuration**. *Path does not exist* or *No files found*: check the value in step 6 and the upload in step 3. *Table already exists* or *already managed by another pipeline*: one of the 7 pipeline table names exists from an earlier pipeline; ask the presenter. Never drop a schema to fix it.

**The dashboard's alert widgets** show **0** and no rows until the job's `waste_alert` task has run once, because step 9 created the empty `gold.waste_alerts`. Skipped that statement? Then they show an error until the first job run, which creates the table too; in the job `waste_alert` always runs before `refresh_dashboard`, so the refresh still works.

**Could not download the files?** Upload them from the [`data/`](data/) folder of this repo.

### Genie Code (optional)

Instead of pasting the GitHub file in steps 4–5, you can let **Genie Code** write the pipeline. **Pick one option only**: both create the same tables, and Free Edition allows one pipeline of each type.

**Heads-up:** Genie may name columns differently; the Job alert step (notebook 03) expects the GitHub file's columns. To go all the way to the Job, use the GitHub file.

**+ New → ETL pipeline**, name `lakeflow_inventory_genie`, default catalog `workspace`, default schema `silver` → **Start with an empty file**, **SQL** → open **Genie Code** (sparkle icon). Paste prompts 1–3 at once. Then click **Run pipeline** yourself (the prompts already give the volume path; set the `source_path` parameter of step 6 only if the generated code uses `:source_path`). In the job (step 9), Task 1 is then pipeline `lakeflow_inventory_genie`.

Prompt 1:

```text
Build a medallion pipeline named lakeflow_inventory_genie, in SQL (SQL files only, no Python) from the CSV files in the volume /Volumes/workspace/bronze/lakeflow_raw/, in the catalog workspace: bronze.inventory, a typed silver.inventory, and the gold views gold.waste_by_store_day, gold.waste_by_product and gold.waste_by_supplier with waste_rate_pct (the store-day view also counts products_reported; store and supplier names come from samples.bakehouse).
```

Prompt 2:

```text
Add data quality rules in the SQL code: in silver.inventory, drop rows with negative counts, more wasted than baked, no product or a future date, and only warn on unknown stores (IDs outside 3000000-3000047) or sold + wasted above baked. In gold.waste_by_store_day, add two warnings: complete_store_day (all 6 products reported) and plausible_waste_rate (waste rate at most 15%).
```

Prompt 3:

```text
Stores resend corrected reports for the same store, day and product, and sometimes void one (operation = 'DELETE'); the latest submitted_at wins. Keep the current version in silver.inventory_current and the full history in silver.inventory_history, and build the gold views from the current version. Use SQL (AUTO CDC). Do not run the pipeline; a Dry run (validation only) is fine.
```

## Session materials

| File | Use it for |
|---|---|
| [pipeline/inventory_pipeline.sql](pipeline/inventory_pipeline.sql) | The whole pipeline in one SQL file, for the Lakeflow Pipelines Editor. |
| [queries/session4_queries.sql](queries/session4_queries.sql) | The presenter's four verification queries (Q1 row counts, Q1b rows dropped by silver, Q2 incomplete store-days, Q3 a corrected report), each with its expected result after batches 1+2 and after batch 3. Plain SQL for the SQL editor. |
| [data/](data/) | The CSV batches (1–3 for the lab, 4–5 optional replay). |
| [data/inventory_batch_4.csv](data/inventory_batch_4.csv) | Extra batch, drop it any time after batch 3 to replay ingestion. See [Play again: extra batches](#play-again-extra-batches). |
| [data/inventory_batch_5.csv](data/inventory_batch_5.csv) | Extra batch, drop it any time after batch 3 to replay ingestion. See [Play again: extra batches](#play-again-extra-batches). |
| [03 — Waste alert](03_Waste_Alert.sql) | The job's second task: flags store-days whose waste rate is above a threshold (task parameter `threshold`, default 7.0 %), adds them to `gold.waste_alerts` (it creates the table if it does not exist), and passes `alert_count` to the If/else task. |
| [04 — Waste dashboard](04_lakeflow_waste_dashboard.lvdash.json) | Optional. A one-page dashboard (top store-days, waste by product, the latest alerts) that the job refreshes when there are alerts. Import it, choose your warehouse, publish it. It reads `gold.waste_by_store_day`, `gold.waste_by_product` and `gold.waste_alerts` in your default catalog. |
| [02 — Explore, schedule and homework](02_Explore_Schedule_and_Homework.sql) | **Optional.** Follow the rows from bronze to gold, read the data quality numbers (silver and gold), see a corrected report in SCD Type 1 and Type 2, the job steps in detail, and the homework. Every query shows its expected result. |

Use **Serverless** compute for the notebooks (03, the job task, and the optional 02). They contain a few ready-made Python cells, so a SQL warehouse is not enough. You do not need to write or read Python.

## What we will build

Everything goes into the series' medallion schemas `workspace.bronze`, `workspace.silver` and `workspace.gold` (created in Session 2; checklist step 1 shows how to create a missing one). The lab writes into the shared bronze/silver/gold schemas next to Session 2's tables; it never changes them (`bronze.transactions`, `silver.transactions`, `gold.sales`, `gold.sales_metrics`, `gold.store_details`, `gold.customer_summary`, `gold.customer_metrics`). Your other objects from Sessions 1–3 are not touched either. Every table comment starts with *Added in Session 4*.

```
bronze.lakeflow_raw ─▶ bronze.inventory ─▶ silver.inventory ─┬─▶ silver.inventory_current ─┬─▶ gold.waste_by_store_day
(volume, CSV files)                                          │                             ├─▶ gold.waste_by_product
                                                             │                             └─▶ gold.waste_by_supplier
                                                             └─▶ silver.inventory_history
```

| Table | Type | What it holds |
|---|---|---|
| `bronze.inventory` | Streaming table | Keeps every source row, with CSV column types inferred; no quality filtering yet. Adds the file name and the time it was read. A **streaming table** processes each source row once: each run reads only the files it has not seen yet (tracked in its checkpoint). A full refresh replays all files. |
| `silver.inventory` | Streaming table | Clear types and six **expectations** (data quality rules): four drop bad rows, two warn and keep them. |
| `silver.inventory_current` | Streaming table, AUTO CDC, SCD Type 1 | One row per store, day and product: the latest report. **CDC** (change data capture) applies corrections and voids. **SCD Type 1** keeps only the latest version. |
| `silver.inventory_history` | Streaming table, AUTO CDC, SCD Type 2 | Every version of every report, with `__START_AT` and `__END_AT`. **SCD Type 2** keeps the full audit trail. |
| `gold.waste_by_store_day` · `gold.waste_by_product` · `gold.waste_by_supplier` | Materialized views | Waste rate by store and day (with name, city, country and size from `samples.bakehouse.sales_franchises`), by product, and by supplier (from `samples.bakehouse.sales_suppliers`). A **materialized view** is a stored query result over all current data, up to date as of its last refresh. `gold.waste_by_store_day` also counts `products_reported` and has two **business expectations** on the aggregate, both warn: `complete_store_day` (all 6 products reported) and `plausible_waste_rate` (between 0 and 15 %). |

| Step | What you do |
|---|---|
| 1 · Ingest | Create a Unity Catalog volume and upload two CSV files to it; the pipeline's **Auto Loader** ingests them |
| 2 · Build | **+ New → ETL pipeline**, paste the SQL file, add the `source_path` parameter (**Settings → Parameters → Edit**), **Dry run**, **Run pipeline** |
| 3 · Trust | The pipeline graph, the **Data quality** tab for silver (row rules) and gold (business rules on the aggregate) |
| 4 · Correct | A store re-sends yesterday's report: SCD Type 1 shows the fix, SCD Type 2 keeps the history |
| 5 · Orchestrate | A **Lakeflow Job**: the pipeline, then a waste-alert notebook, an **If/else** decision and a dashboard refresh; a file-arrival trigger and a failure email; then the live drop of batch 3 |

## Free Edition notes

- **Build exactly one pipeline**: `lakeflow_inventory` (GitHub file) or `lakeflow_inventory_genie` (Genie Code), not both. Free Edition allows one active pipeline of each type. Do not create a second pipeline for practice; edit the one you have.
- **Shared schemas.** The lab writes into the shared bronze/silver/gold schemas next to Session 2's tables; it never changes them. One pipeline publishes to all three schemas: its default schema is `silver`, and the SQL file names the schema of every table (`bronze.inventory`, `gold.waste_by_store_day`, ...). Serverless pipelines use the default publishing mode, which *"allows a single pipeline to write to multiple catalogs and schemas"* ([docs](https://docs.databricks.com/aws/en/ldp/migrate-to-dpm)).
- **Never `DROP SCHEMA` to start over.** To replay the data, use **Run pipeline → Full refresh all**: it rebuilds only the pipeline's own tables. Deleting the pipeline keeps its tables by default ([docs](https://docs.databricks.com/aws/en/ldp/unity-catalog)).
- **Triggered mode only.** The pipeline runs when you click Run or when the job starts it, then stops. Never switch it to Continuous.
- **Daily compute allowance.** Free Edition has a daily compute quota. The data here is tiny, but pause the job trigger after the session.
- **Serverless start-up can take a few minutes** on the first run. That is normal; do not stop it.
- **Find your catalog name** in **Catalog** in the left sidebar. It is usually `workspace`.
- **Outbound internet is restricted to trusted domains** in Free Edition, and GitHub access might not be available from the workspace. That is why you download the files to your computer and upload them to the volume.

## Play again: extra batches

After the live drop you can watch the pipeline work again, as often as you like, with two more files: [`data/inventory_batch_4.csv`](data/inventory_batch_4.csv) (28 November) and [`data/inventory_batch_5.csv`](data/inventory_batch_5.csv) (29 November). Use one or both, in any order: they do not depend on each other.

1. Download a file (open → **Download raw file**).
2. Upload it to the same volume, `/Volumes/workspace/bronze/lakeflow_raw/`, as in checklist step 3. One file per run shows best what each file changes.
3. With the job's **file-arrival trigger** on, the job starts by itself (its first check can take a few minutes). Without a trigger, or with a paused one, click **Run now** on the job; no job? Click **Run pipeline**. Do not choose *Full refresh*.
4. Look again: the pipeline graph (only the new file is read), the **Data quality** tabs of `silver.inventory` and `gold.waste_by_store_day`, the `waste_alert` task, and the queries of the optional notebook 02.
5. On Free Edition, **pause the job trigger** when you are done.

Each file is one new day for all 48 stores, plus a few surprises:

| | `inventory_batch_4.csv` · 291 rows | `inventory_batch_5.csv` · 292 rows |
|---|---|---|
| New day | 28 November, 287 regular reports | 29 November, 287 regular reports |
| Corrections of earlier reports | The Baking Lab `3000009`, 27 Nov, Pearly Pies: wasted 4 → **8**, sold 29 → **25** (its store-day goes from 7.0 % to **8.3 %**, a new alert) · Suita Sweets `3000029`, 23 Nov, Outback Oatmeal: baked 49 → **54**, sold 46 → **51** | Sapporo Sweets `3000020`, 27 Nov, Orchard Oasis: wasted 2 → **7**, sold 31 → **26** · Sweetie Pies `3000040`, 24 Nov, Tokyo Tidbits: wasted 3 → **1**, sold 48 → **50** |
| A void (`DELETE`) | Sweet Temptations `3000014`, 26 Nov, Golden Gate Ginger | Aomori Appetites `3000045`, 25 Nov, Orchard Oasis |
| Dropped by silver | `R001473` wasted (54) more than baked (42) · `R001739` report date 2062-11-28 | `R001810` negative wasted units · `R002030` no product |
| Kept, but warned | `R001681` sold + wasted more than baked (also counted: `R001473`) | `R002011` sold + wasted more than baked · `R002031` the unknown store `3000048` |
| A product missing | Crumbly Creations `3000017` sent no Pearly Pies report | Okayama Ovens `3000041` sent no Golden Gate Ginger report |
| High waste | Kanazawa Konfections `3000027`: **11.0 %** | Sugar High `3000036`: **10.2 %** |

**Expected results**, after batches 1–3 plus the extra file(s):

| | + batch 4 | + batch 5 | + batches 4 and 5 |
|---|---|---|---|
| Rows: `bronze.inventory` · `silver.inventory` · `silver.inventory_current` · `silver.inventory_history` | 1742 · 1736 · 1724 · 1734 | 1743 · 1737 · 1725 · 1735 | 2034 · 2026 · 2010 · 2023 |
| New rows into bronze (per run) | 291 | 292 | 291 and 292 |
| `silver.inventory` **Data quality**, the run that read the file | batch 4: `counts_add_up` **2**, `waste_within_baked` **1**, `not_in_future` **1**, the others **0** | batch 5: `has_product` **1**, `non_negative_counts` **1**, `known_store` **1**, `counts_add_up` **1**, the others **0** | each run as in the two columns before |
| `gold.waste_by_store_day`: `complete_store_day` failed · `plausible_waste_rate` failed | **6** · **0** | **7** · **0** | **10** · **0** |
| `waste_alert` (threshold 7.0): `alert_count` | **5** | **4** | **7** |

The new incomplete store-days: batch 4 adds Sugar Rush `3000003` 28 Nov (its Tokyo Tidbits row was dropped), Crumbly Creations `3000017` 28 Nov (missing) and Sweet Temptations `3000014` 26 Nov (voided). Batch 5 adds Butter Babies `3000011` 29 Nov (dropped), Okayama Ovens `3000041` 29 Nov (missing), Aomori Appetites `3000045` 25 Nov (voided) and the unknown store `3000048` 29 Nov (1 product). As in step 11, the gold numbers assume the view was recomputed in full; `products_reported <> 6` always lists them all.

The alert rows, besides Chiba Chews 26 Nov **7.7 %** and Golden Crumbs 24 Nov **7.1 %** from batch 3: batch 4 adds Kanazawa Konfections 28 Nov **11.0 %**, The Baking Lab 27 Nov **8.3 %** (because of the correction) and Sugar Shack 28 Nov **7.7 %**; batch 5 adds Sugar High 29 Nov **10.2 %** and Baked Bliss 29 Nov **7.5 %**.

Want the files again from the start? **Run pipeline → Full refresh all** replays every file in the volume. Never drop a schema.

## Additional practice

Import the optional notebook [02 — Explore, schedule and homework](02_Explore_Schedule_and_Homework.sql) and open Part 5. About 30 minutes:

1. Add a `known_supplier` data quality rule, and find out why a new rule checks old rows only after a **full refresh**.
2. Build a new materialized view, `gold.sell_through_by_city`: units sold as a percent of units baked.
3. Count how many reports were corrected at least once, from the history table.

Each task shows the expected numbers. Try it yourself first.

## Learn more

These resources are optional enrichment:

| Topic | Official documentation |
|---|---|
| Lakeflow Spark Declarative Pipelines | [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/) |
| Ingestion and Lakeflow Connect | [Ingestion overview](https://docs.databricks.com/aws/en/ingestion/overview) |
| Data quality rules | [Manage data quality with pipeline expectations](https://docs.databricks.com/aws/en/ldp/expectations) |
| Corrections and history | [The AUTO CDC APIs: simplify change data capture](https://docs.databricks.com/aws/en/ldp/cdc) |
| Reading files | [`read_files` table-valued function](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files) |
| Pipeline event log | [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs) |
| Scheduling | [Trigger jobs when new files arrive](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) |
| Branching and task values | [If/else task](https://docs.databricks.com/aws/en/jobs/if-else) · [Task values](https://docs.databricks.com/aws/en/jobs/task-values) · [Dashboard task](https://docs.databricks.com/aws/en/jobs/dashboard) |
| Upload files | [Upload files to a Unity Catalog volume](https://docs.databricks.com/aws/en/ingestion/file-upload/upload-to-volume) |
| Free Edition limits | [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) |

## Dataset

Three CSV files of synthetic franchise inventory reports, 1451 rows in total, with 10 columns (plus the two [extra batches](#play-again-extra-batches), same columns):

`report_id`, `franchiseID`, `report_date`, `product`, `baked_units`, `sold_units`, `wasted_units`, `supplierID`, `submitted_at`, `operation`

| File | Rows | Contents |
|---|---|---|
| `inventory_batch_1.csv` | 578 | 48 stores × 6 products × 2 days (23–24 November 2026) = 576 reports, plus 2 extra dirty rows |
| `inventory_batch_2.csv` | 582 | 2 new days (25–26 November) = 576 reports, plus 1 extra dirty row, 4 corrections and 1 void (`DELETE`) |
| `inventory_batch_3.csv` | 291 | 1 new day (27 November) = 288 reports, plus 3 corrections: the live drop |

The store IDs (`3000000`–`3000047`), supplier IDs (`4000000`–`4000026`) and product names match the Databricks built-in sample `samples.bakehouse`. `operation` is `UPSERT` (a new or corrected report) or `DELETE` (a voided report). `submitted_at` is when the store sent the report; it decides which version is the newest.

Seven rows are wrong on purpose, so the data quality rules have something to find. Three are **extra rows** appended to a batch (they are not one of the regular 48 × 6 reports). Four are **regular reports with a changed value**.

| report_id | Kind | Problem | Rule(s) | Result |
|---|---|---|---|---|
| R000035 | changed value | wasted (50) more than baked (35) | `waste_within_baked` and `counts_add_up` | dropped once, but counted in **both** rules; that is why `counts_add_up` shows 2 failures |
| R000124 | changed value | negative sold units | `non_negative_counts` | dropped; corrected in batch 3 (`R001450`) |
| R000354 | changed value | sold + wasted more than baked | `counts_add_up` | kept, counted |
| R000671 | changed value | supplier `4000099`, not a real supplier | none (the homework adds one) | kept; *Unknown supplier* in gold |
| R000577 | extra row | store `3000048`, not a real store (as in Session 2) | `known_store` | kept, counted; *Unknown store* in gold |
| R000578 | extra row | no product | `has_product` | dropped |
| R001155 | extra row | report date 2062-11-25 (a typo for 2026) | `not_in_future` | dropped |

**What the gold rules find.** `complete_store_day` checks each store-day of `gold.waste_by_store_day`, not single rows, (unlike silver, a streaming table that checks only the new rows of each run). `SELECT * FROM workspace.gold.waste_by_store_day WHERE products_reported <> 6` lists the incomplete store-days at any time. After batches 1 + 2: **4** store-days on 23 November have fewer than 6 products: Floured Fantasies `3000005` (Pearly Pies, dropped by `waste_within_baked`), Kyoto Kravings `3000007` (Outback Oatmeal, voided by CDC), Sapporo Sweets `3000020` (Tokyo Tidbits, dropped by `non_negative_counts`) and the unknown store `3000048` (1 product). After batch 3: **3**, because Sapporo Sweets re-sent its Tokyo Tidbits report (`R001450`). `plausible_waste_rate` finds **0** at both stages (store-day rates run from 3.6 % to 7.7 %).

The files contain no organizational or customer data.
