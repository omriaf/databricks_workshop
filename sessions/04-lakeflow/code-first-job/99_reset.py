# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 99 · Reset (start the demo again)
# MAGIC
# MAGIC Drops **only** the objects of the code-first job, one by one: the 8 `_code_first` tables, the view
# MAGIC `silver.inventory_current_code_first`, and the volume `bronze.checkpoints_code_first` with its files.
# MAGIC Without the checkpoints the streams forget which files they read, so the next job run starts from the first file.
# MAGIC
# MAGIC **It never drops a schema.** `bronze`, `silver` and `gold` are shared: they hold Session 2/3's tables
# MAGIC (`bronze.transactions`, `silver.transactions`, `gold.sales`, ...) and the pipeline's tables. Do not replace the list
# MAGIC below with `DROP SCHEMA ... CASCADE`: that would delete other sessions' work.
# MAGIC
# MAGIC The pipeline's equivalent is one button: **Full refresh all**. Here it is a notebook, and you must remember to
# MAGIC delete the checkpoints *and* the tables together: deleting only one of them leaves the two out of step.
# MAGIC
# MAGIC Not part of the job. It does **not** touch the raw files (`bronze.lakeflow_raw`), the pipeline, or its tables.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.dropdown("confirm", "no", ["no", "yes"], "Really drop the _code_first objects?")
catalog = dbutils.widgets.get("catalog")

# !!! ONLY these names. NEVER `DROP SCHEMA`: bronze / silver / gold are shared with Session 2/3 and the pipeline. !!!
VIEWS = ["silver.inventory_current_code_first"]
TABLES = [
    "bronze.inventory_code_first",
    "silver.inventory_code_first",
    "silver.quality_metrics_code_first",
    "silver.inventory_current_with_tombstones_code_first",
    "silver.inventory_history_code_first",
    "gold.waste_by_store_day_code_first",
    "gold.waste_by_product_code_first",
    "gold.waste_by_supplier_code_first",
]
VOLUMES = ["bronze.checkpoints_code_first"]

# COMMAND ----------

if dbutils.widgets.get("confirm") != "yes":
    dbutils.notebook.exit("Nothing dropped. Set the 'confirm' box to yes to drop the _code_first objects.")

for kind, names in (("VIEW", VIEWS), ("TABLE", TABLES), ("VOLUME", VOLUMES)):
    for name in names:
        spark.sql(f"DROP {kind} IF EXISTS {catalog}.{name}")
        print(f"dropped {kind.lower()} {catalog}.{name}")
print("Schemas bronze / silver / gold left as they are. Run the job again to rebuild the _code_first objects.")
