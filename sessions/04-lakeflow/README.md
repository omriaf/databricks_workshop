# Session 4 — From Raw to Trusted

**Modernize Your Pipelines with Lakeflow & Declarative Pipelines · 15 December 2026 · 45 minutes · Presented in Hebrew**

[← All sessions](../../README.md#sessions) · [← Session 3](../03-genie/README.md) · [Next: Unity Catalog & Governance →](../05-governance/README.md)

Every evening each Bakehouse store reports, per product, how many units it **baked**, **sold** and **wasted**. Sometimes it re-sends a **corrected** report for an earlier day, or **voids** one. In this session you ingest these raw CSV files with **Lakeflow Connect**, and build one **Lakeflow Spark Declarative Pipeline** (formerly DLT): bronze → silver → gold, with automatic data quality checks, corrections handled by **AUTO CDC**, and a schedule with **Lakeflow Jobs**.

No Python is needed, and no prior pipeline experience. Basic SQL helps. Use your own Free Edition workspace. All data is synthetic.

## Before the workshop: get the files

1. Sign in to your [Free Edition workspace](https://www.databricks.com/learn/free-edition).
2. Download the three data files below and save them in one folder on your computer. Do not open or change them.
3. Download the two notebooks below: open each one on GitHub and click **Download raw file**.
4. In Databricks, click **Workspace → Import → File**, and import both `.sql` notebooks.
5. Open the pipeline file link below and keep the tab open. In the session you copy its text with **Copy raw file**.

That is all. In the session, notebook 01 creates the volume `/Volumes/workspace/session4_practice/raw_files/`, and you upload the CSV files there.

| What | File | Download (main branch) | Release asset (tag `session4-v1`) |
|---|---|---|---|
| Data, day 1–2 | `inventory_batch_1.csv` | [download](https://raw.githubusercontent.com/omriaf/databricks_workshop/main/sessions/04-lakeflow/data/inventory_batch_1.csv) | `inventory_batch_1.csv` |
| Data, day 3–4 + corrections | `inventory_batch_2.csv` | [download](https://raw.githubusercontent.com/omriaf/databricks_workshop/main/sessions/04-lakeflow/data/inventory_batch_2.csv) | `inventory_batch_2.csv` |
| Data, the live drop | `inventory_batch_3.csv` | [download](https://raw.githubusercontent.com/omriaf/databricks_workshop/main/sessions/04-lakeflow/data/inventory_batch_3.csv) | `inventory_batch_3.csv` |
| Notebook 01 | `01_Setup_and_Catch_Up.sql` | [open](01_Setup_and_Catch_Up.sql) → **Download raw file** | — |
| Notebook 02 | `02_Explore_Schedule_and_Homework.sql` | [open](02_Explore_Schedule_and_Homework.sql) → **Download raw file** | — |
| Pipeline (copy, no download) | `inventory_pipeline.sql` | [open](pipeline/inventory_pipeline.sql) → **Copy raw file** | `inventory_pipeline.sql` |

If a data link opens the file as text in your browser, press **Ctrl+S** (or **Cmd+S** on a Mac) to save it as a `.csv`.

**Could not download the files?** No problem. Notebook 01 has a **catch-up cell**: one click writes the same files into your volume.

If your catalog is not named `workspace` (check **Catalog** in the left sidebar), change it in the `catalog` box at the top of each notebook, and in the two pipeline settings described in notebook 01. Nothing else needs editing.

## Session materials

| File | Use it for |
|---|---|
| [01 — Setup and catch-up](01_Setup_and_Catch_Up.sql) | Create the schema and volume, upload the files (or run the one-click catch-up cell), build and run the pipeline, and the live drop. |
| [02 — Explore, schedule and homework](02_Explore_Schedule_and_Homework.sql) | Follow the rows from bronze to gold, read the data quality numbers, see a corrected report in SCD Type 1 and Type 2, schedule the pipeline with a job, and the homework. Every query shows its expected result. |
| [pipeline/inventory_pipeline.sql](pipeline/inventory_pipeline.sql) | The whole pipeline in one SQL file, for the Lakeflow Pipelines Editor. |
| [data/](data/) | The three CSV batches. |

Use **Serverless** compute for both notebooks. They contain a few Python cells (the catalog box and the catch-up), so a SQL warehouse is not enough.

## What we will build

Everything goes into the new schema `workspace.session4_practice`. Your objects from Sessions 1–3 are not touched. Every table comment starts with *Added in Session 4*.

```
raw_files volume ─▶ bronze_inventory ─▶ silver_inventory ─┬─▶ inventory_current ─▶ gold_waste_by_store_day
(3 CSV files)                                              │                      ├─▶ gold_waste_by_product
                                                           │                      └─▶ gold_waste_by_supplier
                                                           └─▶ inventory_history
```

| Table | Type | What it holds |
|---|---|---|
| `bronze_inventory` | Streaming table | Every CSV line as it came, plus the file name and the time it was read. A **streaming table** reads only new data, and processes each row once. |
| `silver_inventory` | Streaming table | Clear types and six **expectations** (data quality rules): four drop bad rows, two warn and keep them. |
| `inventory_current` | Streaming table, AUTO CDC, SCD Type 1 | One row per store, day and product: the latest report. **CDC** (change data capture) applies corrections and voids. **SCD Type 1** keeps only the latest version. |
| `inventory_history` | Streaming table, AUTO CDC, SCD Type 2 | Every version of every report, with `__START_AT` and `__END_AT`. **SCD Type 2** keeps the full audit trail. |
| `gold_waste_by_store_day` · `gold_waste_by_product` · `gold_waste_by_supplier` | Materialized views | Waste rate by store and day (with name, city, country and size from `samples.bakehouse.sales_franchises`), by product, and by supplier (from `samples.bakehouse.sales_suppliers`). A **materialized view** is a stored query result over all current data, up to date as of its last refresh. |

| Step | What you do |
|---|---|
| 1 · Ingest | Upload two CSV files to a volume: file ingestion with **Lakeflow Connect** |
| 2 · Build | **+ New → ETL pipeline**, paste the SQL file, set the source path, **Dry run**, **Run pipeline** |
| 3 · Trust | The pipeline graph, the **Data quality** tab, and what silver left out |
| 4 · Correct | A store re-sends yesterday's report: SCD Type 1 shows the fix, SCD Type 2 keeps the history |
| 5 · Schedule | A **Lakeflow Job** with a file-arrival trigger and a failure email; then the live drop of batch 3 |

## Free Edition notes

- **Build exactly one pipeline.** Free Edition allows one active pipeline of each type. Do not create a second pipeline for practice; edit the one you have.
- **Triggered mode only.** The pipeline runs when you click Run or when the job starts it, then stops. Never switch it to Continuous.
- **Daily compute allowance.** Free Edition has a daily compute quota. The data here is tiny, but pause the job trigger after the session.
- **Serverless start-up can take a few minutes** on the first run. That is normal; do not stop it.
- **Find your catalog name** in **Catalog** in the left sidebar. It is usually `workspace`.
- **Outbound internet is blocked** in Free Edition notebooks. That is why the catch-up cell builds the files itself instead of downloading them.

## Additional practice

Open [02 — Explore, schedule and homework](02_Explore_Schedule_and_Homework.sql), Part 5. About 30 minutes:

1. Add a `known_supplier` data quality rule, and find out why a new rule checks old rows only after a **full refresh**.
2. Build a new materialized view, `gold_sell_through_by_city`: units sold as a percent of units baked.
3. Count how many reports were corrected at least once, from the history table.

Each task shows the expected numbers. Try it yourself first.

## Presenter materials and solutions

You can ignore these files as an attendee.

- [Instructor/00_Lesson_Walkthrough.sql](Instructor/00_Lesson_Walkthrough.sql): the timed lesson flow, what to click and what to say, and the presenter checklist.
- [Instructor/homework_SOLUTION.sql](Instructor/homework_SOLUTION.sql): homework answers and SQL.
- [scripts/generate_inventory_data.py](scripts/generate_inventory_data.py): builds the three CSV files (deterministic, standard library only).
- [scripts/verify_and_simulate.py](scripts/verify_and_simulate.py): checks the files and simulates the pipeline to produce every expected number in the notebooks.

## Learn more

These resources are optional enrichment:

| Topic | Official documentation |
|---|---|
| Lakeflow Spark Declarative Pipelines | [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/) |
| Data quality rules | [Manage data quality with pipeline expectations](https://docs.databricks.com/aws/en/ldp/expectations) |
| Corrections and history | [The AUTO CDC APIs: simplify change data capture](https://docs.databricks.com/aws/en/ldp/cdc) |
| Reading files | [`read_files` table-valued function](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files) |
| Pipeline event log | [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs) |
| Scheduling | [Trigger jobs when new files arrive](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) |
| Upload files | [Upload files to a Unity Catalog volume](https://docs.databricks.com/aws/en/ingestion/file-upload/upload-to-volume) |
| Free Edition limits | [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) |

## Dataset

Three CSV files of synthetic franchise inventory reports, 1451 rows in total, with 10 columns:

`report_id`, `franchiseID`, `report_date`, `product`, `baked_units`, `sold_units`, `wasted_units`, `supplierID`, `submitted_at`, `operation`

| File | Rows | Contents |
|---|---|---|
| `inventory_batch_1.csv` | 578 | 48 stores × 6 products × 2 days (23–24 November 2026), plus 2 dirty rows |
| `inventory_batch_2.csv` | 582 | 2 new days (25–26 November), 4 corrections, 1 void (`DELETE`), 1 dirty row |
| `inventory_batch_3.csv` | 291 | 1 new day (27 November) and 3 corrections: the live drop |

The store IDs (`3000000`–`3000047`), supplier IDs (`4000000`–`4000026`) and product names match the Databricks built-in sample `samples.bakehouse`. `operation` is `UPSERT` (a new or corrected report) or `DELETE` (a voided report). `submitted_at` is when the store sent the report; it decides which version is the newest.

A few rows are wrong on purpose, so the data quality rules have something to find:

| report_id | Problem | Rule | Result |
|---|---|---|---|
| R000035 | wasted (50) more than baked (35) | `waste_within_baked` | dropped |
| R000124 | negative sold units | `non_negative_counts` | dropped; corrected in batch 3 (`R001450`) |
| R000578 | no product | `has_product` | dropped |
| R001155 | report date 2062-11-25 (a typo for 2026) | `not_in_future` | dropped |
| R000354 | sold + wasted more than baked | `counts_add_up` | kept, counted |
| R000577 | store `3000048`, not a real store (as in Session 2) | `known_store` | kept, counted; *Unknown store* in gold |
| R000671 | supplier `4000099`, not a real supplier | none (homework adds one) | kept; *Unknown supplier* in gold |

The files are generated by `scripts/generate_inventory_data.py`. They contain no organizational or customer data.
