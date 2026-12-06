# Session 4 — From Raw to Trusted

**Modernize Your Pipelines with Lakeflow & Declarative Pipelines · 15 December 2026 · 45 minutes · Presented in Hebrew**

[← All sessions](../../README.md#sessions) · [← Session 3](../03-genie/README.md) · [Next: Unity Catalog & Governance →](../05-governance/README.md)

Every evening each Bakehouse store reports, per product, how many units it **baked**, **sold** and **wasted**. Sometimes it re-sends a **corrected** report for an earlier day, or **voids** one. In this session you upload these raw CSV files to a Unity Catalog volume, ingest them with **Auto Loader**, and build one **Lakeflow Spark Declarative Pipeline** (formerly DLT): bronze → silver → gold, with automatic data quality checks, corrections handled by **AUTO CDC**, and a schedule with **Lakeflow Jobs**. *"Lakeflow Connect offers connectors to ingest data from local files, popular enterprise applications, databases, cloud storage, message buses, and more"* ([ingestion overview](https://docs.databricks.com/aws/en/ingestion/overview)); for real source systems you would use one of its managed connectors (for example Salesforce or SQL Server).

No Python coding knowledge is needed, and no prior pipeline experience. The notebooks contain a few ready-made Python cells; you only click Run. Basic SQL helps. Use your own Free Edition workspace. All data is synthetic.

## Before the workshop: get the files

1. Sign in to your [Free Edition workspace](https://www.databricks.com/learn/free-edition).
2. Download the three data files below: open each file, click **Download raw file**, and save it in one folder. Do not open or change them.
3. Download the three notebooks below the same way: open each file, click **Download raw file**.
4. In Databricks, click **Workspace → Import → File**, and import the three `.sql` notebooks.
5. Open the pipeline file below and keep the tab open. In the session you copy its text with **Copy raw file**.
6. Optional: download the dashboard file `04_lakeflow_waste_dashboard.lvdash.json` and import it the same way. The job can refresh it; without it the job simply has one task less.

That is all. In the session, notebook 01 creates the volume `/Volumes/workspace/bronze/lakeflow_raw/`, and you upload the CSV files there.

| What | File | How to get it |
|---|---|---|
| Data, days 1–2 | [`data/inventory_batch_1.csv`](data/inventory_batch_1.csv) | open → **Download raw file** |
| Data, days 3–4 + corrections | [`data/inventory_batch_2.csv`](data/inventory_batch_2.csv) | open → **Download raw file** |
| Data, the live drop | [`data/inventory_batch_3.csv`](data/inventory_batch_3.csv) | open → **Download raw file** |
| Notebook 01 | [`01_Setup_and_Catch_Up.sql`](01_Setup_and_Catch_Up.sql) | open → **Download raw file** → import |
| Notebook 02 | [`02_Explore_Schedule_and_Homework.sql`](02_Explore_Schedule_and_Homework.sql) | open → **Download raw file** → import |
| Notebook 03, the job's alert task | [`03_Waste_Alert.sql`](03_Waste_Alert.sql) | open → **Download raw file** → import |
| Dashboard (optional) | [`04_lakeflow_waste_dashboard.lvdash.json`](04_lakeflow_waste_dashboard.lvdash.json) | open → **Download raw file** → import |
| Pipeline (copy, no download) | [`pipeline/inventory_pipeline.sql`](pipeline/inventory_pipeline.sql) | open → **Copy raw file** in the session |

**Could not download the files?** No problem. Notebook 01 has a **catch-up cell** that writes the same files into your volume: delete its first line, `%skip`, then click **Run** on that cell. The `%skip` line keeps **Run all** from writing files behind your back; if you uploaded the files yourself, leave it in place.

If your catalog isn't `workspace` (check **Catalog** in the left sidebar), change the `catalog` box at the top of notebook 01 and copy the paths it prints. Notebooks 02 and 03 find your catalog by themselves. Nothing else needs editing, except one step if you import the optional dashboard:

**Dashboard, catalog not `workspace`:** after the import, open the dashboard → **Data** tab → for each of its 3 datasets choose your catalog in the **catalog** drop-down above the query → **Publish**. Its queries name only `gold.<table>` (schema and table, no catalog), so the drop-down sets the catalog.

## Session materials

| File | Use it for |
|---|---|
| [01 — Setup and catch-up](01_Setup_and_Catch_Up.sql) | Make sure the schemas `bronze` / `silver` / `gold` exist, create the volume `bronze.lakeflow_raw`, upload the files (or use the catch-up cell), build and run the pipeline, and the live drop. |
| [02 — Explore, schedule and homework](02_Explore_Schedule_and_Homework.sql) | Follow the rows from bronze to gold, read the data quality numbers, see a corrected report in SCD Type 1 and Type 2, build the job (pipeline → waste alert → If/else → dashboard refresh), and the homework. Every query shows its expected result. |
| [03 — Waste alert](03_Waste_Alert.sql) | The job's second task: flags store-days whose waste rate is above a threshold (task parameter `threshold`, default 7.0 %), adds them to `gold.waste_alerts`, and passes `alert_count` to the If/else task. |
| [04 — Waste dashboard](04_lakeflow_waste_dashboard.lvdash.json) | Optional. A one-page dashboard (top store-days, waste by product, the latest alerts) that the job refreshes when there are alerts. Import it, choose your warehouse, publish it. It reads `gold.waste_by_store_day`, `gold.waste_by_product` and `gold.waste_alerts` in your default catalog. |
| [pipeline/inventory_pipeline.sql](pipeline/inventory_pipeline.sql) | The whole pipeline in one SQL file, for the Lakeflow Pipelines Editor. |
| [data/](data/) | The three CSV batches. |
| [code-first-job/](code-first-job/) | Optional, presenter comparison: the same pipeline written as a code-first PySpark Job, orchestrated by Lakeflow Jobs, with the trade-offs of each approach. |

Use **Serverless** compute for the notebooks. They contain a few ready-made Python cells (the catalog box, the printed paths and the catch-up), so a SQL warehouse is not enough. You do not need to write or read Python.

## What we will build

Everything goes into the series' medallion schemas `workspace.bronze`, `workspace.silver` and `workspace.gold` (created in Session 2; notebook 01 creates them if you skipped it). The lab writes into the shared bronze/silver/gold schemas next to Session 2's tables; it never changes them (`bronze.transactions`, `silver.transactions`, `gold.sales`, `gold.sales_metrics`, `gold.store_details`, `gold.customer_summary`, `gold.customer_metrics`). Your other objects from Sessions 1–3 are not touched either. Every table comment starts with *Added in Session 4*.

```
bronze.lakeflow_raw ─▶ bronze.inventory ─▶ silver.inventory ─┬─▶ silver.inventory_current ─┬─▶ gold.waste_by_store_day
(volume, 3 CSV files)                                        │                             ├─▶ gold.waste_by_product
                                                             │                             └─▶ gold.waste_by_supplier
                                                             └─▶ silver.inventory_history
```

| Table | Type | What it holds |
|---|---|---|
| `bronze.inventory` | Streaming table | Keeps every source row, with CSV column types inferred; no quality filtering yet. Adds the file name and the time it was read. A **streaming table** processes each source row once: each run reads only the files it has not seen yet (tracked in its checkpoint). A full refresh replays all files. |
| `silver.inventory` | Streaming table | Clear types and six **expectations** (data quality rules): four drop bad rows, two warn and keep them. |
| `silver.inventory_current` | Streaming table, AUTO CDC, SCD Type 1 | One row per store, day and product: the latest report. **CDC** (change data capture) applies corrections and voids. **SCD Type 1** keeps only the latest version. |
| `silver.inventory_history` | Streaming table, AUTO CDC, SCD Type 2 | Every version of every report, with `__START_AT` and `__END_AT`. **SCD Type 2** keeps the full audit trail. |
| `gold.waste_by_store_day` · `gold.waste_by_product` · `gold.waste_by_supplier` | Materialized views | Waste rate by store and day (with name, city, country and size from `samples.bakehouse.sales_franchises`), by product, and by supplier (from `samples.bakehouse.sales_suppliers`). A **materialized view** is a stored query result over all current data, up to date as of its last refresh. |

| Step | What you do |
|---|---|
| 1 · Ingest | Upload two CSV files to a Unity Catalog volume; the pipeline's **Auto Loader** ingests them |
| 2 · Build | **+ New → ETL pipeline**, paste the SQL file, add the `source_path` parameter (**Settings → Parameters → Edit**), **Dry run**, **Run pipeline** |
| 3 · Trust | The pipeline graph, the **Data quality** tab, and what silver left out |
| 4 · Correct | A store re-sends yesterday's report: SCD Type 1 shows the fix, SCD Type 2 keeps the history |
| 5 · Orchestrate | A **Lakeflow Job**: the pipeline, then a waste-alert notebook, an **If/else** decision and a dashboard refresh; a file-arrival trigger and a failure email; then the live drop of batch 3 |

## Free Edition notes

- **Build exactly one pipeline**, named `lakeflow_inventory`. Free Edition allows one active pipeline of each type. Do not create a second pipeline for practice; edit the one you have.
- **Shared schemas.** The lab writes into the shared bronze/silver/gold schemas next to Session 2's tables; it never changes them. One pipeline publishes to all three schemas: its default schema is `silver`, and the SQL file names the schema of every table (`bronze.inventory`, `gold.waste_by_store_day`, ...). Serverless pipelines use the default publishing mode, which *"allows a single pipeline to write to multiple catalogs and schemas"* ([docs](https://docs.databricks.com/aws/en/ldp/migrate-to-dpm)).
- **Never `DROP SCHEMA` to start over.** To replay the data, use **Run pipeline → Full refresh all**: it rebuilds only the pipeline's own tables. Deleting the pipeline keeps its tables by default ([docs](https://docs.databricks.com/aws/en/ldp/unity-catalog)); see the presenter checklist for removing them one by one.
- **Triggered mode only.** The pipeline runs when you click Run or when the job starts it, then stops. Never switch it to Continuous.
- **Daily compute allowance.** Free Edition has a daily compute quota. The data here is tiny, but pause the job trigger after the session.
- **Serverless start-up can take a few minutes** on the first run. That is normal; do not stop it.
- **Find your catalog name** in **Catalog** in the left sidebar. It is usually `workspace`.
- **Outbound internet is restricted to trusted domains** in Free Edition, and GitHub access might not be available from the workspace. That is why the catch-up cell builds the files itself instead of downloading them.

## Additional practice

Open [02 — Explore, schedule and homework](02_Explore_Schedule_and_Homework.sql), Part 5. About 30 minutes:

1. Add a `known_supplier` data quality rule, and find out why a new rule checks old rows only after a **full refresh**.
2. Build a new materialized view, `gold.sell_through_by_city`: units sold as a percent of units baked.
3. Count how many reports were corrected at least once, from the history table.

Each task shows the expected numbers. Try it yourself first.

## Presenter materials and solutions

You can ignore these files as an attendee.

- [Instructor/00_Lesson_Walkthrough.sql](Instructor/00_Lesson_Walkthrough.sql): the timed lesson flow, what to click and what to say, and the presenter checklist (including how to reset safely: Full refresh, or drop only the pipeline's 7 tables; never a schema).
- [Instructor/slides_outline.md](Instructor/slides_outline.md): the 10-minute slide outline for the opening (Steps 1-2) and three flash slides used later, with speaker notes.
- [Instructor/homework_SOLUTION.sql](Instructor/homework_SOLUTION.sql): homework answers and SQL.
- [Instructor/inventory_job.yaml](Instructor/inventory_job.yaml): the four-task job `lakeflow_inventory_job` from notebook 02 Part 4, as a bundle resource (reference only; attendees use the UI).
- [scripts/generate_inventory_data.py](scripts/generate_inventory_data.py): builds the three CSV files (deterministic, standard library only).
- [scripts/verify_and_simulate.py](scripts/verify_and_simulate.py): checks the files and simulates the pipeline to produce every expected number in the notebooks.
- [scripts/ownership_guard.py](scripts/ownership_guard.py): used by both checkers; finds every table, schema and path a notebook's Python writes to, so nothing outside Session 4's own names is touched.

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

Three CSV files of synthetic franchise inventory reports, 1451 rows in total, with 10 columns:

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

The files are generated by `scripts/generate_inventory_data.py`. They contain no organizational or customer data.

**Maintainer note:** every link in this guide is relative, so it works on whichever branch you view on GitHub. The notebooks contain no GitHub links that a step depends on: they refer back to the GitHub tab opened from this guide. A GitHub Release with tag `session4-v1` and the assets `inventory_batch_1.csv`, `inventory_batch_2.csv`, `inventory_batch_3.csv` and `inventory_pipeline.sql` is planned, like Sessions 1–2; nothing here depends on it.
