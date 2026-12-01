-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 4 · Homework solution (instructor)
-- MAGIC
-- MAGIC Try the homework in `02_Explore_Schedule_and_Homework` first.
-- MAGIC Tasks 1 and 2 change the **pipeline source file** (`inventory_pipeline.sql` in the Lakeflow Pipelines Editor), not this notebook. Paste the SQL there.
-- MAGIC Task 3 runs here. **Compute:** Serverless.
-- MAGIC
-- MAGIC The expected numbers come from `scripts/verify_and_simulate.py`, which simulates the pipeline on the three CSV files.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 1 · `known_supplier` (warn)
-- MAGIC
-- MAGIC Add one line to the `CONSTRAINT` list of `silver_inventory` in the pipeline file. Put a comma after the line before it:
-- MAGIC
-- MAGIC ```sql
-- MAGIC   CONSTRAINT counts_add_up       EXPECT (sold_units + wasted_units <= baked_units),
-- MAGIC   CONSTRAINT known_supplier      EXPECT (supplierID BETWEEN 4000000 AND 4000026)
-- MAGIC ```
-- MAGIC
-- MAGIC **Answers**
-- MAGIC - After a normal **Run pipeline**: **0** failed records (or no numbers). No new files arrived, so the streaming table checked no rows.
-- MAGIC - After **Full refresh all**: **1** failed record: `R000671` (store `3000015`, 2026-11-25, Austin Almond Biscotti, supplier `4000099`). It is a warn rule, so the row stays; silver has **1447** rows.
-- MAGIC - **Why different:** a streaming table processes each row once. A new rule applies to new rows only. A full refresh re-reads all files from the start, so every row is checked again. (Use full refresh with care in production: it reprocesses everything.)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 2 · `gold_sell_through_by_city`
-- MAGIC
-- MAGIC Add this to the end of the pipeline file, then **Dry run** and **Run pipeline**:
-- MAGIC
-- MAGIC ```sql
-- MAGIC CREATE OR REFRESH MATERIALIZED VIEW gold_sell_through_by_city
-- MAGIC COMMENT 'Added in Session 4 (homework). Units sold as a percent of units baked, per city.'
-- MAGIC AS SELECT COALESCE(f.city, 'Unknown store') AS city, f.country,
-- MAGIC   SUM(c.baked_units) AS baked_units, SUM(c.sold_units) AS sold_units,
-- MAGIC   ROUND(100 * SUM(c.sold_units) / SUM(c.baked_units), 1) AS sell_through_pct
-- MAGIC FROM inventory_current c
-- MAGIC LEFT JOIN samples.bakehouse.sales_franchises f ON c.franchiseID = f.franchiseID
-- MAGIC GROUP BY ALL;
-- MAGIC ```
-- MAGIC
-- MAGIC **Expected:** 48 rows. Portland 93.5 % (sold ÷ baked = 1515 / 1620) is the highest known city · Seattle 92.0 % (2587 / 2811, two stores) · Las Vegas and San Francisco 91.0 % are the lowest · Unknown store 94.9 % (37 / 39).
-- MAGIC
-- MAGIC Common mistakes: an inner `JOIN` (the unknown store silently disappears, as in Session 2), or grouping by `f.name` instead of `f.city` (Seattle splits into two rows).

-- COMMAND ----------

-- Check Task 2 (run after the pipeline has the new view)
USE CATALOG workspace;   -- change only if your catalog has another name
USE SCHEMA session4_practice;

SELECT * FROM gold_sell_through_by_city ORDER BY sell_through_pct DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 3 · How many reports were corrected at least once?
-- MAGIC **Expected: 5.** Tokyo Treats (`3000001`) 24 November Golden Gate Ginger has 3 versions; `3000012` 23 Nov Outback Oatmeal, `3000025` 24 Nov Pearly Pies, `3000033` 26 Nov Austin Almond Biscotti and `3000044` 23 Nov Tokyo Tidbits have 2 each.
-- MAGIC
-- MAGIC **Why not `3000020` (23 Nov, Tokyo Tidbits)?** Its first report (`R000124`) had negative sold units and was dropped by `non_negative_counts`, so it never reached silver. Only the corrected report (`R001450`, batch 3) did, so the history has one version.

-- COMMAND ----------

SELECT COUNT(*) AS corrected_reports
FROM (
  SELECT franchiseID, report_date, product
  FROM inventory_history
  GROUP BY ALL
  HAVING COUNT(*) > 1
);

-- COMMAND ----------

-- The details: every key with more than one version
SELECT franchiseID, report_date, product, COUNT(*) AS versions
FROM inventory_history
GROUP BY ALL
HAVING COUNT(*) > 1
ORDER BY versions DESC, franchiseID;
