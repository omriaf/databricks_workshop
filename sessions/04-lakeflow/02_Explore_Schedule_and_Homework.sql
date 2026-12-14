-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 4 · Explore the results, schedule the pipeline, homework (OPTIONAL helper)
-- MAGIC
-- MAGIC > **Optional helper. The session does not need this notebook.** In the session you check the results in the pipeline graph, its **Data quality** tab, and the job run (Session 4 README, checklist steps 8-11). Use this notebook afterwards to explore and verify every number, for the job steps in detail, and for the homework.
-- MAGIC
-- MAGIC Run this notebook **after** your pipeline `lakeflow_inventory` has finished one green run (README checklist step 7).
-- MAGIC
-- MAGIC | Part | What you do |
-- MAGIC | --- | --- |
-- MAGIC | 1 | Follow the rows from raw to trusted: bronze → silver → current → history → gold |
-- MAGIC | 2 | See the data quality numbers: row rules in silver, business rules in gold |
-- MAGIC | 3 | A corrected report: SCD Type 1 shows the fix, SCD Type 2 keeps the audit trail |
-- MAGIC | 4 | Orchestrate with Lakeflow Jobs: the pipeline, a waste alert, an If/else decision and a dashboard refresh |
-- MAGIC | 5 | Homework (about 30 minutes) |
-- MAGIC
-- MAGIC **Compute:** **Serverless** (top right). **Your catalog:** nothing to change. Run the first cell: it finds the one catalog that has your pipeline's tables (`silver.inventory_current`). Only if it finds none or several, it tells you what to do. A name you type in the `catalog` box always wins.
-- MAGIC
-- MAGIC Each query shows the **expected result** in its title. "First run" means batches 1 and 2 are loaded. "After batch 3" means you also did the live drop.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Played again with the extra batches 4 and 5?** The expected results in this notebook are for batches 1–3. For the numbers after `inventory_batch_4.csv` and/or `inventory_batch_5.csv`, see the section *Play again: extra batches* in the Session 4 README.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # --- BEGIN FIND CATALOG ---
-- MAGIC # FIND YOUR CATALOG · leave the "catalog" box at the top empty and this cell finds it for you.
-- MAGIC # It looks for the one catalog that has the pipeline's table silver.inventory_current.
-- MAGIC # Type a catalog name in the box only if this cell asks you to, then run the cell again.
-- MAGIC dbutils.widgets.text("catalog", "", "Catalog (empty = find it)")
-- MAGIC
-- MAGIC def _exists(check, name):
-- MAGIC     try:
-- MAGIC         return check(name)
-- MAGIC     except Exception:
-- MAGIC         return False
-- MAGIC
-- MAGIC def _has_raw_volume(c):
-- MAGIC     try:
-- MAGIC         dbutils.fs.ls(f"/Volumes/{c}/bronze/lakeflow_raw/")
-- MAGIC         return True
-- MAGIC     except Exception:
-- MAGIC         return False
-- MAGIC
-- MAGIC catalog = dbutils.widgets.get("catalog").strip()
-- MAGIC if catalog:
-- MAGIC     if not _exists(spark.catalog.tableExists, f"`{catalog}`.silver.inventory_current"):
-- MAGIC         raise Exception(f"Catalog '{catalog}' has no table silver.inventory_current. "
-- MAGIC                         "Check the name in the 'catalog' box, or empty the box to find it automatically.")
-- MAGIC else:
-- MAGIC     all_catalogs = [row[0] for row in spark.sql("SHOW CATALOGS").collect()]
-- MAGIC     with_table = [c for c in all_catalogs if _exists(spark.catalog.tableExists, f"`{c}`.silver.inventory_current")]
-- MAGIC     if len(with_table) == 1:
-- MAGIC         catalog = with_table[0]
-- MAGIC     elif len(with_table) > 1:
-- MAGIC         raise Exception("More than one catalog has silver.inventory_current: " + ", ".join(with_table)
-- MAGIC                         + ". Type the right one in the 'catalog' box at the top, then run this cell again.")
-- MAGIC     else:
-- MAGIC         with_volume = [c for c in all_catalogs if _has_raw_volume(c)]
-- MAGIC         if with_volume:
-- MAGIC             raise Exception(f"Catalog '{with_volume[0]}' has the volume bronze.lakeflow_raw but no table "
-- MAGIC                             "silver.inventory_current yet. Run the pipeline lakeflow_inventory first (README step 7), "
-- MAGIC                             "then run this cell again.")
-- MAGIC         raise Exception("No catalog has the table silver.inventory_current yet. "
-- MAGIC                         "Create and run the pipeline lakeflow_inventory first (README steps 2-7), then run this cell again.")
-- MAGIC
-- MAGIC # Only the catalog is set. Every query below names its schema: bronze., silver. or gold.
-- MAGIC spark.sql("USE CATALOG IDENTIFIER(:c)", args={"c": catalog})
-- MAGIC print(f"Using catalog: {catalog} · schemas: bronze, silver, gold")
-- MAGIC # --- END FIND CATALOG ---

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 1 · From raw to trusted, one layer at a time
-- MAGIC
-- MAGIC ### 1a · Rows in each table
-- MAGIC Expected, first run: **1160 · 1156 · 1150 · 1155**. After batch 3: **1451 · 1447 · 1439 · 1446**.
-- MAGIC - Silver has 4 rows fewer than bronze: four rows broke a **DROP ROW** rule.
-- MAGIC - Current has fewer rows than silver: corrections *replace* a row, and the void *removes* one.
-- MAGIC - History keeps every version, so it has more rows than current.

-- COMMAND ----------

SELECT 'bronze.inventory'         AS table_name, COUNT(*) AS row_count FROM bronze.inventory         UNION ALL
SELECT 'silver.inventory',                       COUNT(*)              FROM silver.inventory         UNION ALL
SELECT 'silver.inventory_current',               COUNT(*)              FROM silver.inventory_current UNION ALL
SELECT 'silver.inventory_history',               COUNT(*)              FROM silver.inventory_history;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1b · Bronze: one row per CSV line, and the file it came from
-- MAGIC Expected: `inventory_batch_1.csv` **578**, `inventory_batch_2.csv` **582**, and after the live drop `inventory_batch_3.csv` **291**.
-- MAGIC Each run read only the files it had not seen before.

-- COMMAND ----------

SELECT source_file, COUNT(*) AS rows_read, MIN(ingested_at) AS ingested_at
FROM bronze.inventory
GROUP BY ALL
ORDER BY source_file;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1c · Which rows did silver leave out?
-- MAGIC Expected: **4 rows**. `R000035` wasted more than it baked · `R000124` negative sold units · `R000578` no product · `R001155` report date in 2062 (a typo for 2026).
-- MAGIC
-- MAGIC `R000035` breaks **two** rules: `waste_within_baked` (DROP ROW) and `counts_add_up` (warn). It is dropped once, but counted in both rules. That is why `counts_add_up` shows 2 failures in Part 2, while only one of its rows (`R000354`) is still in silver.
-- MAGIC
-- MAGIC **DROP ROW** does not move bad rows to a separate table. They are simply not in silver. You still find them in bronze, which keeps every source row, with CSV column types inferred; no quality filtering yet.

-- COMMAND ----------

SELECT b.report_id, b.franchiseID, b.report_date, b.product, b.baked_units, b.sold_units, b.wasted_units, b.source_file
FROM bronze.inventory b
LEFT ANTI JOIN silver.inventory s ON b.report_id = s.report_id
ORDER BY b.report_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1d · Rows that broke a *warn* rule are kept
-- MAGIC Expected: **2 rows**. `R000354` sold + wasted is more than baked (`counts_add_up`) · `R000577` store `3000048` is not a known store (`known_store`). Session 2 had the same unknown store.

-- COMMAND ----------

SELECT report_id, franchiseID, report_date, product, baked_units, sold_units, wasted_units
FROM silver.inventory
WHERE franchiseID NOT BETWEEN 3000000 AND 3000047
   OR sold_units + wasted_units > baked_units
ORDER BY report_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1e · Gold: waste rate by product, and by supplier
-- MAGIC Expected, after batch 3: *Pearly Pies* has the highest waste rate (**10.5 %**), *Austin Almond Biscotti* the lowest (**2.6 %**).
-- MAGIC
-- MAGIC In the supplier view, supplier `4000099` shows as **Unknown supplier** (32 units baked). It is not in `samples.bakehouse.sales_suppliers`. The `LEFT JOIN` keeps it visible instead of losing it.

-- COMMAND ----------

SELECT * FROM gold.waste_by_product ORDER BY waste_rate_pct DESC;

-- COMMAND ----------

SELECT * FROM gold.waste_by_supplier ORDER BY waste_rate_pct DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 2 · Data quality numbers
-- MAGIC
-- MAGIC **In the UI:** open the pipeline, click `silver.inventory` in the graph, then open the **Data quality** tab. Do the same for `gold.waste_by_store_day`.
-- MAGIC
-- MAGIC **In SQL:** every run writes an **event log**. The query below reads the expectation results from it, one row per run, table and rule.
-- MAGIC Only the owner of the pipeline can read its event log, so run it in your own workspace.
-- MAGIC
-- MAGIC Expected `failed_records` for `silver.inventory`, **first run**: `counts_add_up` **2**, and **1** each for `has_product`, `non_negative_counts`, `waste_within_baked`, `not_in_future` and `known_store`. The batch 3 run: **0** for every rule (a streaming table checks only the new rows).
-- MAGIC
-- MAGIC Expected for `gold.waste_by_store_day` (two business rules on the aggregate, both warn): `complete_store_day` **4** failed of 193 store-days in the first run, **3** of 241 in the batch 3 run; `plausible_waste_rate` **0** in both. Unlike silver, these rules check the gold result, every store-day, not only the new rows. The batch 3 numbers assume the view was recomputed in full; if that update refreshed it incrementally, it may count only the store-days that changed. Query 2b always lists every incomplete store-day. (The docs differ here: the [CREATE MATERIALIZED VIEW](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-materialized-view) page says a view with expectations is fully refreshed on each update, the [incremental refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh) page says warn expectations can refresh incrementally.)
-- MAGIC
-- MAGIC Metrics exist for warn and DROP ROW rules. With a FAIL UPDATE rule, the first bad row fails that table's flow and the pipeline update fails; flows that do not depend on it may still finish. FAIL UPDATE records no metrics.

-- COMMAND ----------

SELECT update_id,
       MIN(event_time)        AS run_time,
       e.dataset              AS dataset,
       e.name                 AS expectation,
       SUM(e.passed_records)  AS passed_records,
       SUM(e.failed_records)  AS failed_records
FROM (
  SELECT origin.update_id AS update_id,
         timestamp        AS event_time,
         explode(from_json(details:flow_progress:data_quality:expectations,
                 'array<struct<name: string, dataset: string, passed_records: bigint, failed_records: bigint>>')) AS e
  FROM event_log(TABLE(silver.inventory))
  WHERE event_type = 'flow_progress'
)
GROUP BY update_id, e.dataset, e.name
ORDER BY run_time, dataset, expectation;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 2b · Which store-days broke the gold rule `complete_store_day`?
-- MAGIC A store-day should report all 6 products. Expected, first run: **4 rows**, all on 23 November:
-- MAGIC Floured Fantasies (`3000005`, 5: its Pearly Pies row was dropped by `waste_within_baked`) · Kyoto Kravings (`3000007`, 5: its Outback Oatmeal report was **voided**, so CDC removed it) · Sapporo Sweets (`3000020`, 5: its Tokyo Tidbits row was dropped by `non_negative_counts`) · *Unknown store* (`3000048`, 1).
-- MAGIC After batch 3: **3 rows**. Sapporo Sweets is complete again: batch 3 re-sent its Tokyo Tidbits report with correct numbers.
-- MAGIC
-- MAGIC A row rule in silver cannot see this: each of these rows is fine (or gone). Only the aggregate shows that a store-day is incomplete. The rule warns, so the store-days stay in gold and are counted.

-- COMMAND ----------

SELECT report_date, franchiseID, store_name, products_reported, baked_units, wasted_units, waste_rate_pct
FROM gold.waste_by_store_day
WHERE products_reported <> 6
ORDER BY report_date, franchiseID;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 3 · A corrected report: Type 1 shows the fix, Type 2 keeps the audit trail
-- MAGIC
-- MAGIC The **Tokyo Treats** store (`3000001`) sent its report for **24 November, Golden Gate Ginger**: 2 units wasted.
-- MAGIC The next morning it found it had miscounted yesterday's waste, and re-sent the report: **7** wasted. In batch 3 it corrected it once more: **5** wasted.
-- MAGIC
-- MAGIC AUTO CDC uses `SEQUENCE BY submitted_at` to know which report is the newest, even if files arrive out of order.
-- MAGIC
-- MAGIC ### 3a · SCD Type 1: only the latest report
-- MAGIC Expected: **1 row**. First run: `R001156`, wasted **7**. After batch 3: `R001449`, wasted **5**.

-- COMMAND ----------

SELECT report_id, franchiseID, report_date, product, baked_units, sold_units, wasted_units, submitted_at
FROM silver.inventory_current
WHERE franchiseID = 3000001 AND report_date = '2026-11-24' AND product = 'Golden Gate Ginger';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3b · SCD Type 2: every version, with when it was valid
-- MAGIC Expected after batch 3: **3 rows**.
-- MAGIC
-- MAGIC | report_id | wasted_units | `__START_AT` | `__END_AT` |
-- MAGIC | --- | --- | --- | --- |
-- MAGIC | R000295 | 2 | 2026-11-24 22:26:26 | 2026-11-25 09:15:00 |
-- MAGIC | R001156 | 7 | 2026-11-25 09:15:00 | 2026-11-27 10:05:00 |
-- MAGIC | R001449 | 5 | 2026-11-27 10:05:00 | *null* (the current version) |
-- MAGIC
-- MAGIC After the first run you see only the first 2 rows, and the second one is still open (`__END_AT` is null).

-- COMMAND ----------

SELECT report_id, baked_units, sold_units, wasted_units, __START_AT, __END_AT
FROM silver.inventory_history
WHERE franchiseID = 3000001 AND report_date = '2026-11-24' AND product = 'Golden Gate Ginger'
ORDER BY __START_AT;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3c · A voided report
-- MAGIC **Kyoto Kravings** (`3000007`) voided its report for **23 November, Outback Oatmeal** (`operation = 'DELETE'`, sent 2026-11-25 11:11:00).
-- MAGIC Expected: `silver.inventory_current` has **no row** for it (`in_current` = 0). `silver.inventory_history` keeps the old version, closed at `__END_AT` = 2026-11-25 11:11:00.

-- COMMAND ----------

SELECT h.report_id, h.wasted_units, h.__START_AT, h.__END_AT,
       (SELECT COUNT(*) FROM silver.inventory_current c
        WHERE c.franchiseID = 3000007 AND c.report_date = '2026-11-23' AND c.product = 'Outback Oatmeal') AS in_current
FROM silver.inventory_history h
WHERE h.franchiseID = 3000007 AND h.report_date = '2026-11-23' AND h.product = 'Outback Oatmeal';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3d · The correction flows into gold
-- MAGIC The gold views read `silver.inventory_current`, so they always use the latest report. Tokyo Treats on 24 November:
-- MAGIC first run **7.6 %** waste (the highest store-day of all), after batch 3 **6.9 %**. Nobody edited a gold table.

-- COMMAND ----------

SELECT report_date, store_name, city, country, baked_units, sold_units, wasted_units, waste_rate_pct
FROM gold.waste_by_store_day
ORDER BY waste_rate_pct DESC
LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 4 · Production-ready: orchestrate the pipeline and what comes after it, with Lakeflow Jobs
-- MAGIC
-- MAGIC A **job** runs tasks for you on a trigger, in the order you set. The pipeline builds the trusted tables; the job decides what happens next.
-- MAGIC **Declarative for the tables, code for the rest, and the job orchestrates both and decides what happens next.**
-- MAGIC
-- MAGIC Before you start: import **`03_Waste_Alert.sql`** (**Workspace → Import → File**). Optional: import **`04_lakeflow_waste_dashboard.lvdash.json`** the same way, open it, choose your SQL warehouse if it asks, and click **Publish** (the job can only refresh a published dashboard). Its alert widgets show an error until the alert task has run once, because that task creates `gold.waste_alerts` (if you already created it with the `CREATE TABLE` statement in README checklist step 9, the widgets show **0**). The job always runs `waste_alert` before `refresh_dashboard`.
-- MAGIC
-- MAGIC **Catalog not `workspace`? One step for the dashboard:** the dashboard does not use the catalog this notebook found. Open the dashboard → **Data** tab → for **each of its 3 datasets**, choose your catalog in the **catalog** drop-down above the query (keep the query as it is: it names only `gold.<table>`, so the drop-down sets the catalog) → **Publish** again.
-- MAGIC
-- MAGIC 1. Click **Jobs & Pipelines** in the left sidebar → **Create** → **Job**. Name the job `lakeflow_inventory_job`.
-- MAGIC 2. **Task 1, the pipeline.** **Task name** `run_pipeline`, **Type** **Pipeline**, **Pipeline** `lakeflow_inventory`. Leave *Full refresh* off. Click **Create task**.
-- MAGIC    - The task name can be anything (the UI may suggest one, for example `lakeflow_inventory`). If yours is different, use **your** name wherever these steps say `run_pipeline`, in particular in **Depends on** of `waste_alert`.
-- MAGIC 3. **Task 2, the alert.** Click **Add task** → **Notebook**.
-- MAGIC    - **Task name** `waste_alert` · **Source** Workspace · **Path**: pick your imported `03_Waste_Alert` with the file browser · **Compute** Serverless.
-- MAGIC    - **Depends on** `run_pipeline`.
-- MAGIC    - **Parameters** → **Add**: key `threshold`, value `7.0`. Click **Create task**.
-- MAGIC 4. **Task 3, the decision.** Click **Add task** → **If/else condition**.
-- MAGIC    - **Task name** `check_alerts` · **Depends on** `waste_alert`.
-- MAGIC    - **Condition**: `{{tasks.waste_alert.values.alert_count}}` · operator `>` · `0`. Type the first box exactly: the UI does not suggest task value names. Click **Save task**.
-- MAGIC 5. **Task 4, the dashboard (optional: only if you imported and published it).** Select `check_alerts` in the graph → **Add task** → **Dashboard**.
-- MAGIC    - **Task name** `refresh_dashboard` · **Dashboard** `04_lakeflow_waste_dashboard` · **SQL warehouse** your serverless warehouse (in Free Edition the *Serverless Starter Warehouse*).
-- MAGIC    - **Depends on** `check_alerts (true)` (the default). Optional: under **Subscribers** add yourself to get an email snapshot after each refresh. Click **Save task**.
-- MAGIC    - Skipped the dashboard? Leave this task out. The job works the same with three tasks.
-- MAGIC 6. Click **Add trigger** and choose **one** of these:
-- MAGIC    - **File arrival**, storage location: the path printed by the cell below (usually `/Volumes/workspace/bronze/lakeflow_raw/`). The job starts when a new file lands. It checks about once a minute.
-- MAGIC    - **Scheduled**, every day at 06:00, time zone *Asia/Jerusalem*.
-- MAGIC 7. Under **Job notifications**, add your email address for **Failure**.
-- MAGIC 8. Test it: if you have not done the live drop yet, upload `inventory_batch_3.csv` to the volume now (README checklist step 10). With the file-arrival trigger, the job starts by itself within a few minutes; with no trigger or a paused one, click **Run now** on the job. Open **Runs** to watch it.
-- MAGIC    - From now on, let the **job** run the pipeline: do not also click **Run pipeline** in the pipeline editor. A pipeline runs one update at a time, so a second start while the job runs can make one of them fail, and a manual update does not run the alert, the If/else or the dashboard refresh. Use **Run pipeline** only if you skipped the job.
-- MAGIC
-- MAGIC **The job graph, in words:** four boxes in a line. `run_pipeline` → `waste_alert` → `check_alerts`, and from `check_alerts` a **true** arrow to `refresh_dashboard`. The **false** side has no task: if there are no alerts, nothing more runs and the job still ends green.
-- MAGIC
-- MAGIC **What to expect** (threshold `7.0`): `waste_alert` finds **2** store-days, both after the first run and after batch 3 (the rows are listed at the top of `03_Waste_Alert`). So `alert_count` is **2**, `check_alerts` is **true**, and `refresh_dashboard` runs. Click `check_alerts` in the run to see how the condition was evaluated.
-- MAGIC To see the **false** branch: open the `waste_alert` task, change `threshold` to `8`, and click **Run now**. Now `alert_count` is **0**, `check_alerts` is **false**, and `refresh_dashboard` does not run: the run shows it as **Excluded**, and the job is green. Change it back to `7.0` afterwards.
-- MAGIC
-- MAGIC **Free Edition:** keep the pipeline in **Triggered** mode. Never Continuous: the daily compute allowance would run out. After the workshop, click **Pause** on the trigger.
-- MAGIC
-- MAGIC **Monitoring** in one line: the job's **Runs** page shows each run, each task and its duration, and the pipeline's event log (Part 2) keeps every update and quality number.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Uses the catalog chosen by the first cell of this notebook.
-- MAGIC print("Paste this into the file-arrival trigger (storage location):")
-- MAGIC print(f"/Volumes/{spark.catalog.currentCatalog()}/bronze/lakeflow_raw/")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 5 · Homework (about 30 minutes, in your own Free Edition workspace)
-- MAGIC
-- MAGIC Prerequisite: your pipeline has run with **all three files** loaded (1451 rows in `bronze.inventory`).
-- MAGIC Try it yourself first. The expected numbers are below each task.
-- MAGIC
-- MAGIC ### Task 1 · Add a data quality rule (10 min)
-- MAGIC Supplier IDs should be between `4000000` and `4000026` (the 27 suppliers in `samples.bakehouse.sales_suppliers`).
-- MAGIC 1. In your pipeline's SQL file, add a **warn** expectation named `known_supplier` to `silver.inventory`.
-- MAGIC 2. Click **Run pipeline**. Open the **Data quality** tab. How many rows failed `known_supplier`?
-- MAGIC 3. Now click the arrow next to **Run pipeline** → **Full refresh all**. Check the tab again.
-- MAGIC 4. Write one sentence: why are the two numbers different?
-- MAGIC
-- MAGIC Expected: step 2 shows **0** failed records (or no numbers yet): no new files, so no rows were checked. Step 3 shows **1** failed record (`R000671`, supplier `4000099`). Silver still has **1447** rows, because a warn rule keeps the row.
-- MAGIC
-- MAGIC ### Task 2 · A new gold materialized view: sell-through rate by city (15 min)
-- MAGIC **Sell-through rate** = units sold ÷ units baked, in percent. Add a materialized view `gold.sell_through_by_city` to the pipeline:
-- MAGIC - read `silver.inventory_current`, and join `samples.bakehouse.sales_franchises` for `city` and `country`
-- MAGIC - keep the unknown store visible as `Unknown store`, like `gold.waste_by_store_day`
-- MAGIC - columns: `city`, `country`, `baked_units`, `sold_units`, `sell_through_pct` (rounded to 1 decimal)
-- MAGIC
-- MAGIC Expected: **48 rows** (47 cities and *Unknown store*; Seattle has two stores). Highest known city: **Portland, 93.5 %** (1620 baked, 1515 sold). **Seattle: 92.0 %** (2811 baked, 2587 sold). Lowest: **Las Vegas and San Francisco, 91.0 %**. *Unknown store*: 94.9 % (39 baked, 37 sold).
-- MAGIC
-- MAGIC Hint: copy `gold.waste_by_store_day` and change the columns. Click **Dry run** before **Run pipeline**.
-- MAGIC
-- MAGIC ### Task 3 · Read the audit trail (5 min)
-- MAGIC Write one query on `silver.inventory_history`: how many store-day-product reports were corrected at least once (more than one version)?
-- MAGIC
-- MAGIC Expected: **5**. Tokyo Treats 24 November Golden Gate Ginger has **3** versions, the other four have 2.
-- MAGIC
-- MAGIC Why is the store `3000020` (23 November, Tokyo Tidbits) not one of them, even though it sent two reports? Look back at Part 1c.
-- MAGIC
-- MAGIC ### Extra ideas for the job (no expected numbers)
-- MAGIC - Change the `threshold` parameter of the `waste_alert` task (try `6.8` or `8`), run the job, and compare `alert_count` and the rows in `gold.waste_alerts`.
-- MAGIC - **For each** is the other control-flow task: it runs one task once per item in a list. For example, run the alert notebook once per country.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Check yourself
-- MAGIC After Task 2, this returns your new view. Before Task 2 it fails with *table or view not found*. That is expected.

-- COMMAND ----------

SELECT * FROM gold.sell_through_by_city ORDER BY sell_through_pct DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Next session · 5 — Unity Catalog & Governance (29 December 2026)
-- MAGIC
-- MAGIC Today's tables carry comments that start with *Added in Session 4*. In Session 5 we look at who can see them, and at their **lineage**: which file and which table each gold number came from.
-- MAGIC
-- MAGIC Bring: your Free Edition workspace with today's tables in `bronze`, `silver` and `gold`. Pause the job trigger until then.
