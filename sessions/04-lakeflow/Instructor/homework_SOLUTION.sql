-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 4 · Homework solution (instructor)
-- MAGIC
-- MAGIC Try the homework in `02_Explore_Schedule_and_Homework` first.
-- MAGIC Tasks 1 and 2 change the **pipeline source file** (`inventory_pipeline.sql` in the Lakeflow Pipelines Editor), not this notebook. Paste the SQL there.
-- MAGIC Task 3 runs here. **Compute:** Serverless.
-- MAGIC
-- MAGIC The expected numbers come from `scripts/verify_and_simulate.py`, which simulates the pipeline on the three CSV files.
-- MAGIC
-- MAGIC Run the next cell first. It finds your catalog the same way as notebook 02 (no editing); a name typed in the `catalog` box wins.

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
-- MAGIC ## Task 1 · `known_supplier` (warn)
-- MAGIC
-- MAGIC Add one line to the `CONSTRAINT` list of `silver.inventory` in the pipeline file. Put a comma after the line before it:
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
-- MAGIC - **Compare with gold:** the gold rules check the gold result, every store-day, not new rows. Query 2b of notebook 02 lists the same **3** incomplete store-days before and after the full refresh, and the **Full refresh all** run shows `complete_store_day` **3**, `plausible_waste_rate` **0** on the Data quality tab of `gold.waste_by_store_day`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 2 · `gold.sell_through_by_city`
-- MAGIC
-- MAGIC Add this to the end of the pipeline file, then **Dry run** and **Run pipeline**:
-- MAGIC
-- MAGIC ```sql
-- MAGIC CREATE OR REFRESH MATERIALIZED VIEW gold.sell_through_by_city
-- MAGIC COMMENT 'Added in Session 4 (homework). Units sold as a percent of units baked, per city.'
-- MAGIC AS SELECT COALESCE(f.city, 'Unknown store') AS city, f.country,
-- MAGIC   SUM(c.baked_units) AS baked_units, SUM(c.sold_units) AS sold_units,
-- MAGIC   ROUND(100 * SUM(c.sold_units) / SUM(c.baked_units), 1) AS sell_through_pct
-- MAGIC FROM silver.inventory_current c
-- MAGIC LEFT JOIN samples.bakehouse.sales_franchises f ON c.franchiseID = f.franchiseID
-- MAGIC GROUP BY ALL;
-- MAGIC ```
-- MAGIC
-- MAGIC **Expected:** 48 rows. Portland 93.5 % (sold ÷ baked = 1515 / 1620) is the highest known city · Seattle 92.0 % (2587 / 2811, two stores) · Las Vegas and San Francisco 91.0 % are the lowest · Unknown store 94.9 % (37 / 39).
-- MAGIC
-- MAGIC Common mistakes: an inner `JOIN` (the unknown store silently disappears, as in Session 2), or grouping by `f.name` instead of `f.city` (Seattle splits into two rows).

-- COMMAND ----------

-- Check Task 2 (run after the pipeline has the new view). The first cell already chose your catalog and schema.
SELECT * FROM gold.sell_through_by_city ORDER BY sell_through_pct DESC;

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
  FROM silver.inventory_history
  GROUP BY ALL
  HAVING COUNT(*) > 1
);

-- COMMAND ----------

-- The details: every key with more than one version
SELECT franchiseID, report_date, product, COUNT(*) AS versions
FROM silver.inventory_history
GROUP BY ALL
HAVING COUNT(*) > 1
ORDER BY versions DESC, franchiseID;
