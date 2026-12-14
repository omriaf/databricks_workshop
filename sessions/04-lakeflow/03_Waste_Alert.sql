-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 4 · Waste alert: a job task that runs after the pipeline
-- MAGIC
-- MAGIC The pipeline builds the trusted tables. This small notebook is the **next task** in the job `lakeflow_inventory_job` (Session 4 README, checklist step 9): it runs only after the pipeline task is green. It is not a helper: the job needs it.
-- MAGIC
-- MAGIC 1. It reads the gold materialized view `gold.waste_by_store_day` and finds the store-days whose waste rate is **above the threshold** (the `threshold` box, default **7.0** %).
-- MAGIC 2. It adds those rows to its own table, `gold.waste_alerts`, with the time of the run; the first run creates the table, so nothing has to exist before. It never writes to a pipeline table or to any other table in `gold`.
-- MAGIC 3. It passes the number of rows to the next job task as the **task value** `alert_count`. The job's *If/else* task reads it.
-- MAGIC
-- MAGIC **Expected, threshold 7.0:**
-- MAGIC
-- MAGIC | After | Rows | Store-days |
-- MAGIC | --- | --- | --- |
-- MAGIC | First run (batches 1 + 2) | **2** | Tokyo Treats 24 Nov **7.6 %** · Golden Crumbs 24 Nov **7.1 %** |
-- MAGIC | After batch 3 | **2** | Chiba Chews 26 Nov **7.7 %** · Golden Crumbs 24 Nov **7.1 %** |
-- MAGIC
-- MAGIC After batch 3, Tokyo Treats is no longer on the list: its corrected report brought it down to 6.9 %. Chiba Chews is new: batch 3 corrected its report for 26 November upwards.
-- MAGIC With threshold **8** there are **0** rows at both stages.
-- MAGIC
-- MAGIC **Compute:** **Serverless**. **Your catalog:** nothing to change; the first cell finds it, like in notebook 02. You can run this notebook by hand too: it does the same as the job task.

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

-- MAGIC %python
-- MAGIC # THRESHOLD · creates the "threshold" box at the top (waste rate in percent).
-- MAGIC # In the job, the task parameter "threshold" fills this box. Change it there, not here.
-- MAGIC dbutils.widgets.text("threshold", "7.0", "Alert threshold (waste rate %)")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Which store-days are above the threshold?
-- MAGIC `:threshold` reads the `threshold` box. Expected with 7.0: **2 rows** (see the table at the top).

-- COMMAND ----------

SELECT report_date, store_name, city, country, baked_units, wasted_units, waste_rate_pct
FROM gold.waste_by_store_day
WHERE waste_rate_pct > CAST(:threshold AS DOUBLE)
ORDER BY waste_rate_pct DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Keep them in `gold.waste_alerts`
-- MAGIC Each run **adds** its rows, all with the same `alert_time`. Old runs stay, so the table is a small alert log. It is a normal table, not part of the pipeline.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS gold.waste_alerts (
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

INSERT INTO gold.waste_alerts
SELECT current_timestamp(), CAST(:threshold AS DOUBLE),
       report_date, franchiseID, store_name, city, country, baked_units, wasted_units, waste_rate_pct
FROM gold.waste_by_store_day
WHERE waste_rate_pct > CAST(:threshold AS DOUBLE);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Tell the next task how many alerts there are
-- MAGIC A **task value** is a small result that a job task hands to the tasks after it. The job's If/else task reads it as `{{tasks.waste_alert.values.alert_count}}`.
-- MAGIC Run by hand (outside a job), this cell only prints the number.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # TASK VALUE · counts the store-days above the threshold and hands the number to the next job task.
-- MAGIC alert_count = spark.sql(
-- MAGIC     "SELECT COUNT(*) FROM gold.waste_by_store_day WHERE waste_rate_pct > CAST(:threshold AS DOUBLE)",
-- MAGIC     args={"threshold": dbutils.widgets.get("threshold")},
-- MAGIC ).first()[0]
-- MAGIC dbutils.jobs.taskValues.set(key="alert_count", value=alert_count)
-- MAGIC print(f"alert_count = {alert_count} (threshold {dbutils.widgets.get('threshold')} %)")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Optional: make the alert a red run instead
-- MAGIC This notebook never fails on purpose: a red job for good data is confusing. If you *want* the job to fail, and so send its **Failure** email, when there are alerts, add a cell like this at the end:
-- MAGIC
-- MAGIC ```sql
-- MAGIC SELECT CASE WHEN COUNT(*) > 0 THEN raise_error(concat(CAST(COUNT(*) AS STRING), ' store-days above the waste threshold')) END
-- MAGIC FROM gold.waste_by_store_day
-- MAGIC WHERE waste_rate_pct > CAST(:threshold AS DOUBLE);
-- MAGIC ```
-- MAGIC
-- MAGIC `raise_error()` stops the cell with your message, so the task and the job run fail.
