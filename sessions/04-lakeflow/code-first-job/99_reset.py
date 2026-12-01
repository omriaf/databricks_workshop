# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 99 · Reset (start the demo again)
# MAGIC
# MAGIC Drops the whole schema `session4_code_first`: every table, the view, and the `checkpoints` volume with its files.
# MAGIC Without the checkpoints the streams forget which files they read, so the next job run starts from the first file.
# MAGIC
# MAGIC The pipeline's equivalent is one button: **Full refresh all**. Here it is a notebook, and you must remember to
# MAGIC delete the checkpoints *and* the tables together: deleting only one of them leaves the two out of step.
# MAGIC
# MAGIC Not part of the job. It does **not** touch `session4_practice`, the raw files, or the pipeline.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.dropdown("confirm", "no", ["no", "yes"], "Really drop session4_code_first?")
catalog = dbutils.widgets.get("catalog")
SCHEMA = f"{catalog}.session4_code_first"

# COMMAND ----------

if dbutils.widgets.get("confirm") != "yes":
    dbutils.notebook.exit(f"Nothing dropped. Set the 'confirm' box to yes to drop {SCHEMA}.")

spark.sql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
print(f"dropped {SCHEMA} (tables, view, checkpoints volume). Run the job again to rebuild it.")
