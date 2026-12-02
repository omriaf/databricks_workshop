# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 04 · Gold tables
# MAGIC
# MAGIC The same three queries as the pipeline's materialized views, saved as plain tables with `CREATE OR REPLACE TABLE ... AS SELECT`.
# MAGIC
# MAGIC **This is a full recompute on every run:** every row of `silver.inventory_current_code_first` is read again, even if only one report changed.
# MAGIC A materialized view in a serverless pipeline can often refresh **incrementally** (only what changed), and the pipeline
# MAGIC decides that for you. Doing that in your own code would mean tracking changes (for example with Change Data Feed) and merging
# MAGIC each aggregate ourselves. For three small tables, a full recompute is the honest choice.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
CURRENT_VIEW = f"{catalog}.silver.inventory_current_code_first"
GOLD_SCHEMA = f"{catalog}.gold"

# COMMAND ----------

GOLD = {
    "waste_by_store_day": f"""
SELECT c.report_date, c.franchiseID,
  COALESCE(f.name, 'Unknown store') AS store_name, f.city, f.country, f.size,
  SUM(c.baked_units) AS baked_units, SUM(c.sold_units) AS sold_units, SUM(c.wasted_units) AS wasted_units,
  ROUND(100 * SUM(c.wasted_units) / SUM(c.baked_units), 1) AS waste_rate_pct
FROM {CURRENT_VIEW} c
LEFT JOIN samples.bakehouse.sales_franchises f ON c.franchiseID = f.franchiseID
GROUP BY ALL""",
    "waste_by_product": f"""
SELECT product,
  SUM(baked_units) AS baked_units, SUM(sold_units) AS sold_units, SUM(wasted_units) AS wasted_units,
  ROUND(100 * SUM(wasted_units) / SUM(baked_units), 1) AS waste_rate_pct
FROM {CURRENT_VIEW}
GROUP BY ALL""",
    "waste_by_supplier": f"""
SELECT c.supplierID,
  COALESCE(s.name, 'Unknown supplier') AS supplier_name, s.ingredient,
  SUM(c.baked_units) AS baked_units, SUM(c.wasted_units) AS wasted_units,
  ROUND(100 * SUM(c.wasted_units) / SUM(c.baked_units), 1) AS waste_rate_pct
FROM {CURRENT_VIEW} c
LEFT JOIN samples.bakehouse.sales_suppliers s ON c.supplierID = s.supplierID
GROUP BY ALL""",
}

for name, query in GOLD.items():
    spark.sql(f"CREATE OR REPLACE TABLE {GOLD_SCHEMA}.{name}_code_first COMMENT 'Added in Session 4. Code-first Job: full recompute every run.' AS {query}")
    print("rebuilt", f"{GOLD_SCHEMA}.{name}_code_first")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check
# MAGIC Expected after batch 3: `gold.waste_by_store_day_code_first` 241 rows; Pearly Pies waste rate 10.5 %; supplier `4000099` shows as *Unknown supplier*.

# COMMAND ----------

display(spark.sql(f"SELECT count(*) AS store_day_rows FROM {GOLD_SCHEMA}.waste_by_store_day_code_first"))
display(spark.table(f"{GOLD_SCHEMA}.waste_by_product_code_first").orderBy("waste_rate_pct", ascending=False))
display(spark.table(f"{GOLD_SCHEMA}.waste_by_supplier_code_first").orderBy("supplierID"))
