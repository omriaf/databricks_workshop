# Session 4 · Slide outline (presenter)

The 10 minutes of slides that open the session (Steps 1-2 of [00_Lesson_Walkthrough.sql](00_Lesson_Walkthrough.sql), 0-10 min), plus 3 *flash* slides shown for a few seconds later on. Delivery is in Hebrew; the slide text stays in English, like the rest of the materials. Times are approximate and match the walkthrough's sub-timings.

| Slide | Title | Step · min |
| --- | --- | --- |
| 1 | From raw to trusted | 1 · 0-0.5 |
| 2 | The inventory story | 1 · 0.5-2 |
| 3 | What is a pipeline? | 1 · 2-3 |
| 4 | The medallion: bronze, silver, gold | 1 · 3-4 |
| 5 | Poll 1 | 1 · 4-5 |
| 6 | The Lakeflow map | 2 · 5-6 |
| 7 | Unity Catalog and serverless | 2 · 6-7 |
| 8 | Declarative: say *what*, not *how* | 2 · 7-8 |
| 9 | Streaming table or materialized view? | 2 · 8-9.5 |
| 10 | The one takeaway | 2 · 9.5-10 |
| F1 | Where your files go (medallion) | 3 · during the upload |
| F2 | One box vs five tasks | 7 · while the job graph is on screen |
| F3 | Takeaway and next steps | 8 · wrap-up |

## Step 1 · Why pipelines (0-5 min)

### Slide 1 · From raw to trusted
- Session 4: Modernize your pipelines with Lakeflow and Declarative Pipelines.
- Today: raw CSV files → one pipeline → trusted tables → a job that acts on them.
- Follow along in your Free Edition workspace; the session folder link is in the chat.

*Speaker note:* Welcome, post the folder link in the chat now so people can download while you talk.

### Slide 2 · The inventory story
- Every Bakehouse store sends an evening report per product: **baked, sold, wasted**. Waste is money in the bin.
- Raw data is messy: a typo in the year (2062), a negative number, a missing product, an unknown store.
- Reality changes: a store **re-sends** yesterday's report with a correction, or **voids** one.
- Show three CSV lines: a normal report, a correction (`R001156`), a void (`R001160`).

*Speaker note:* Ask "which number is true?" and let it hang; the pipeline answers it in Step 6.

### Slide 3 · What is a pipeline?
- A chain of steps that turns raw files into tables you can trust.
- It runs again by itself when new data arrives, and processes only what is new.
- By hand you would handle: order of steps, retries, "only new files", duplicates, corrections, quality checks.

*Speaker note:* Today we declare the result and let Lakeflow handle that list.

### Slide 4 · The medallion: bronze, silver, gold
- **Bronze**: raw rows as they arrived, `bronze.inventory` (from the files in the volume `bronze.lakeflow_raw`).
- **Silver**: cleaned and checked, `silver.inventory`; the current report `silver.inventory_current` and its history `silver.inventory_history`.
- **Gold**: business answers, `gold.waste_by_store_day`, `gold.waste_by_product`, `gold.waste_by_supplier`.
- Gold feeds the dashboards from Session 3.

*Speaker note:* Same three schemas as Session 2; we only add new tables next to Session 2's, never change them.

### Slide 5 · Poll 1
- *Where are you with Databricks?* First time today / tried it / use it at work.
- *SQL or Python?* SQL / Python / both / neither yet.

*Speaker note:* Today's pipeline is SQL only; the job adds one line of Python. Nobody needs to write code from scratch.

## Step 2 · The Lakeflow map (5-10 min)

### Slide 6 · The Lakeflow map
- **Lakeflow Connect** = ingest: *"Lakeflow Connect offers connectors to ingest data from local files, popular enterprise applications, databases, cloud storage, message buses, and more."* ([docs](https://docs.databricks.com/aws/en/ingestion/overview))
- Today: upload files to a Unity Catalog volume; Auto Loader (`read_files`) in the pipeline ingests them.
- **Lakeflow Spark Declarative Pipelines** (formerly DLT) = transform + data quality.
- **Lakeflow Jobs** = schedule and orchestrate the pipeline, and what happens after it.

*Speaker note:* Managed connectors (Salesforce, SQL Server, ...) mostly need credentials or classic compute, so not on Free Edition today.

### Slide 7 · Unity Catalog and serverless
- Every table has a three-level name: `catalog.schema.table`, for example `workspace.silver.inventory`.
- Files live in a **volume**, governed like a table: `/Volumes/workspace/bronze/lakeflow_raw/`.
- **Serverless**: no cluster to set up; compute starts for the run and stops after it. The first start can take a few minutes.

*Speaker note:* Every value we type today is in the README's *Values you will need* table. Other catalog name? Replace `workspace` in those values.

### Slide 8 · Declarative: say *what*, not *how*
- You write what each table is (a query), not how or in which order to build it.
- The engine reads the `FROM` clauses, draws the graph, and runs the steps in order.
- Data quality rules are one line each (`CONSTRAINT ... EXPECT`): warn, `DROP ROW`, or `FAIL UPDATE`. `DROP ROW` leaves the row out and counts it; it does not quarantine it (bronze still has it). Rules work on rows in silver and on an aggregate in gold (*does every store-day report all 6 products?*).
- The whole pipeline: **76 lines** of SQL.

*Speaker note:* Those 76 lines replace the ordering, file tracking, upsert, history and quality-counting code you would otherwise write and test.

### Slide 9 · Streaming table or materialized view?
- **Streaming table**: each source row processed once; it reads only new files (its checkpoint remembers). Bronze and silver.
- **Materialized view**: a result over all current data, up to date as of its last refresh. Gold.
- A full refresh replays all files and rebuilds both.

*Speaker note:* Ask "new data I process once, or a result over everything?" for each table on the medallion slide.

### Slide 10 · The one takeaway
- For every table, ask one question: *is new data arriving that I process once* (**streaming table**), or *is this a result over all current data* (**materialized view**)?
- Declare it, and Lakeflow does the plumbing: order, retries, data quality, monitoring.

*Speaker note:* "Let's build it." Switch to **Catalog** (README checklist step 1).

## Flash slides (used later)

### F1 · Where your files go (Step 3, during the upload)
- Your two CSV files → the volume `bronze.lakeflow_raw` → Auto Loader → `bronze.inventory`.
- Then `silver.inventory` (6 row rules) → `silver.inventory_current` / `silver.inventory_history` → three `gold.waste_by_*` views (2 business rules on `gold.waste_by_store_day`).
- Batch 3 stays on your laptop: it is the live drop at the end.

*Speaker note:* Leave it up while people upload; it is slide 4 with the arrows drawn in.

### F2 · One box vs five tasks (Step 7, with the job graph on screen)
- Declarative pipeline: **76** lines of SQL, **one** job task.
- Code-first PySpark Job, same tables: **248** lines in 5 hand-wired tasks (3.3×); **299** with the job definition (3.9×) (from [code-first-job/README.md](../code-first-job/README.md)).
- Declarative for the tables, code for the rest, and the job orchestrates both and decides what happens next.

*Speaker note:* The code-first version is not a strawman: it gives task-level retries and step-by-step debugging; the price is that you own every rule.

### F3 · Takeaway and next steps (Step 8)
- Streaming table or materialized view? Declare it, add the quality rules, let Lakeflow run it, and let a job orchestrate it.
- Homework (about 30 min): a `known_supplier` rule, `gold.sell_through_by_city`, count the corrected reports.
- Pause the job trigger after the session to save your daily compute allowance.
- Next: Session 5 (29 December), Unity Catalog and governance: who can see these tables, and their lineage.

*Speaker note:* Run the closing poll ("Want a deeper hands-on session?") and take questions in the chat.
