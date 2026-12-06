# Session 4 · Slide outline (presenter)

The final deck: 13 slides that open the session (Steps 1-2 of [00_Lesson_Walkthrough.sql](00_Lesson_Walkthrough.sql), 0-10 min), then 7 slides used during the hands-on and the wrap-up. Delivery is in Hebrew; the slide text stays in English, like the rest of the materials. Times are approximate and match the walkthrough's sub-timings.

| Slide | Title | Step · min |
| --- | --- | --- |
| 1 | From Raw to Trusted | 1 · 0-0.25 |
| 2 | About me | 1 · 0.25-0.75 |
| 3 | The Databricks A→Z series so far | 1 · 0.75-1.25 |
| 4 | Before we start | 1 · 1.25-2 |
| 5 | Agenda | 1 · 2-2.5 |
| 6 | What is a pipeline? | 1 · 2.5-3.25 |
| 7 | The inventory story | 1 · 3.25-4.25 |
| 8 | What we'll build | 1 · 4.25-5 |
| 9 | The Lakeflow map | 2 · 5-6 |
| 10 | Declarative: say *what*, not *how* | 2 · 6-7.25 |
| 11 | Business rules on gold | 2 · 7.25-8.25 (again in Step 5) |
| 12 | Streaming Table vs Materialized View | 2 · 8.25-9.5 |
| 13 | The one takeaway | 2 · 9.5-10 |
| 14 | Hands-on | 3 · start of the hands-on, during the upload |
| 15 | Free Edition tips | 4 · while serverless starts (stage 1) |
| 16 | Tokyo Treats | 6 · the corrected report |
| 17 | The Job | 7 · while the job graph is on screen |
| 18 | Takeaway and next steps | 8 · wrap-up |
| 19 | Join the next session | 8 · wrap-up |
| 20 | End card | 8 · Q&A |

Removed from the earlier outline: *Poll 1* (for time; the closing poll in Step 8 stays) and *Unity Catalog and serverless* (attendees know both from Sessions 1-3).

## Step 1 · Why pipelines (0-5 min)

### Slide 1 · From Raw to Trusted
- Session 4: Modernize your pipelines with Lakeflow and Declarative Pipelines.
- Today: raw CSV files → one pipeline → trusted tables → a job that acts on them.

*Speaker note:* Welcome. Post the session folder link in the chat now so people can download while you talk.

### Slide 2 · About me
- The presenter's name, role and one line on why pipelines matter to them.

*Speaker note:* 30 seconds, then move on.

### Slide 3 · The Databricks A→Z series so far
- 1 Getting Started with Free Edition · 2 SQL Warehouses · 3 Genie · **4 Lakeflow (today)** · 5 Unity Catalog & Governance · 6 Governed AI & Agents.
- Today builds on Session 2: the same `bronze`, `silver` and `gold` schemas. We add new tables next to Session 2's and never change them.

*Speaker note:* Missed Session 2? Creating the three schemas takes a minute (README checklist step 1).

### Slide 4 · Before we start
- You need: the catalog `workspace` with the schemas `bronze`, `silver`, `gold`.
- Downloaded: the 3 CSV files, notebook `03_Waste_Alert` (imported), optionally the dashboard. The pipeline file `pipeline/inventory_pipeline.sql` is the fallback if anything goes wrong.
- Every value we type today is in the README table *Values you will need*. Other catalog name? Replace `workspace` in those values.

*Speaker note:* Leave this up for a moment; it is the slide people screenshot.

### Slide 5 · Agenda
- Slides (10 min) → upload → build the pipeline (Genie Code live on screen; attendees paste the SQL file from the README) → see what we can trust → a corrected report → a job and the live drop → wrap-up.

### Slide 6 · What is a pipeline?
- A chain of steps that turns raw files into tables you can trust.
- It runs again by itself when new data arrives, and processes only what is new.
- By hand you would handle: order of steps, retries, "only new files", duplicates, corrections, quality checks.

*Speaker note:* Today we declare the result and let Lakeflow handle that list.

### Slide 7 · The inventory story
- Every Bakehouse store sends an evening report per product: **baked, sold, wasted**. Waste is money in the bin.
- Raw data is messy: a typo in the year (2062), a negative number, a missing product, an unknown store.
- Reality changes: a store **re-sends** yesterday's report with a correction, or **voids** one.
- Show three CSV lines: a normal report, a correction (`R001156`), a void (`R001160`).

*Speaker note:* Ask "which number is true?" and let it hang; the pipeline answers it in Step 6 (slide 16).

### Slide 8 · What we'll build
- **Bronze**: raw rows as they arrived, `bronze.inventory` (from the files in the volume `bronze.lakeflow_raw`).
- **Silver**: cleaned and checked, `silver.inventory`; the current report `silver.inventory_current` and its history `silver.inventory_history`.
- **Gold**: business answers, `gold.waste_by_store_day`, `gold.waste_by_product`, `gold.waste_by_supplier`.
- Then a job: the pipeline → a waste alert → an If/else decision → a dashboard refresh.

*Speaker note:* Seven tables in one pipeline, plus one alert table the job writes.

## Step 2 · The Lakeflow map (5-10 min)

### Slide 9 · The Lakeflow map
- **Lakeflow Connect** = ingest: *"Lakeflow Connect offers connectors to ingest data from local files, popular enterprise applications, databases, cloud storage, message buses, and more."* ([docs](https://docs.databricks.com/aws/en/ingestion/overview))
- Today: upload files to a Unity Catalog volume; Auto Loader (`read_files`) in the pipeline ingests them.
- **Lakeflow Spark Declarative Pipelines** (formerly DLT) = transform + data quality.
- **Lakeflow Jobs** = schedule and orchestrate the pipeline, and what happens after it.

*Speaker note:* Managed connectors (Salesforce, SQL Server, ...) mostly need credentials or classic compute, so not on Free Edition today.

### Slide 10 · Declarative: say *what*, not *how*
- You write what each table is (a query), not how or in which order to build it.
- The engine reads the `FROM` clauses, draws the graph, and runs the steps in order.
- Silver **expectations**, one line each (`CONSTRAINT ... EXPECT`): warn (keep and count), `DROP ROW` (leave it out and count; not a quarantine, bronze still has it), or `FAIL UPDATE`.
- The whole pipeline: **76 lines** of SQL.

*Speaker note:* Those 76 lines replace the ordering, file tracking, upsert, history and quality-counting code you would otherwise write and test.

### Slide 11 · Business rules on gold
- Silver checks single rows. Some problems only show in the total: *does every store-day report all 6 products?*
- On `gold.waste_by_store_day`, two expectations on the aggregate, both **WARN** (keep the store-day, count it): `complete_store_day` (`products_reported = 6`) and `plausible_waste_rate` (`waste_rate_pct BETWEEN 0 AND 15`).
- The real count comes in Step 5, from the pipeline's Data quality tab.

*Speaker note:* Do not give the number yet. In Step 5, after the gold Data quality tab, come back to this slide: the 4 incomplete store-days are two rows silver dropped, one voided report and the unknown store.

### Slide 12 · Streaming Table vs Materialized View
- **Streaming table**: each source row processed once; it reads only new files (its checkpoint remembers). Bronze and silver.
- **Materialized view**: a result over all current data, up to date as of its last refresh. Gold.
- A full refresh replays all files and rebuilds both.

*Speaker note:* Ask "new data I process once, or a result over everything?" for each table on slide 8.

### Slide 13 · The one takeaway
- For every table, ask one question: *is new data arriving that I process once* (**streaming table**), or *is this a result over all current data* (**materialized view**)?
- Declare it, and Lakeflow does the plumbing: order, retries, data quality, monitoring.

*Speaker note:* "Let's build it." Switch to slide 14, then to **Catalog** (README checklist step 1).

## Hands-on and wrap-up slides

### Slide 14 · Hands-on (Step 3)
- Catalog → `workspace` → `bronze` → **Create** → **Volume** `lakeflow_raw` (Managed).
- Upload `inventory_batch_1.csv` and `inventory_batch_2.csv`. Keep batch 3: it is the live drop at the end.
- Values: the README table *Values you will need*.

*Speaker note:* Leave it up while people upload.

### Slide 15 · Free Edition tips (Step 4, while serverless starts)
- One active pipeline of each type: build only `lakeflow_inventory`.
- **Triggered** mode only, never Continuous.
- A daily compute allowance: pause the job trigger after the session.
- The first serverless start can take a few minutes; do not stop it.
- Never `DROP SCHEMA` to start over: **Full refresh all** rebuilds only the pipeline's tables.

### Slide 16 · Tokyo Treats (Step 6)
- 24 November, Golden Gate Ginger: wasted **2**, then a correction: **7**; batch 3 corrects it again to **5**.
- **SCD Type 1** (`silver.inventory_current`): only the latest. **SCD Type 2** (`silver.inventory_history`): every version, with `__START_AT` / `__END_AT`.

*Speaker note:* This answers slide 7's "which number is true?".

### Slide 17 · The Job (Step 7, with the job graph on screen)
- `run_pipeline` → `waste_alert` → `check_alerts` → (true) `refresh_dashboard`.
- Declarative pipeline: **76** lines of SQL, **one** job task.
- Code-first PySpark Job, same tables: **248** lines in 5 hand-wired tasks (3.3×); **299** with the job definition (3.9×) (from [code-first-job/README.md](../code-first-job/README.md)).
- Declarative for the tables, code for the rest, and the job orchestrates both and decides what happens next.

*Speaker note:* The code-first version is not a strawman: it gives task-level retries and step-by-step debugging; the price is that you own every rule.

### Slide 18 · Takeaway and next steps (Step 8)
- Streaming table or materialized view? Declare it, add the quality rules, let Lakeflow run it, and let a job orchestrate it.
- Homework (about 30 min): a `known_supplier` rule, `gold.sell_through_by_city`, count the corrected reports.
- Pause the job trigger after the session to save your daily compute allowance.

*Speaker note:* Run the closing poll ("Want a deeper hands-on session?") here.

### Slide 19 · Join the next session (Step 8)
- Session 5 (29 December): Unity Catalog and governance: who can see these tables, and their lineage.
- QR code to the series registration page.

### Slide 20 · End card (Step 8)
- Thank you. Questions in the chat.
