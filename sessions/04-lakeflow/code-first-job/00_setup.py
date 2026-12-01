# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 00 · Setup
# MAGIC
# MAGIC **Session 4 · the code-first comparison.** This job does the same work as `../pipeline/inventory_pipeline.sql`,
# MAGIC written as a code-first PySpark Job: notebooks run as a Lakeflow Job. This first task prepares everything the other tasks need.
# MAGIC
# MAGIC - Creates the schema `session4_code_first`. Nothing here touches `session4_practice` or the pipeline's tables.
# MAGIC - Creates a volume `checkpoints`. A **checkpoint** is the stream's memory: which files and rows it has already processed.
# MAGIC   The declarative pipeline keeps checkpoints for you. Here we choose where they live, and we must delete them to start over.
# MAGIC - Creates the SCD Type 1 target table up front, because `MERGE INTO` needs an existing table.
# MAGIC   (Task 03 rebuilds `inventory_history` itself, so it is not created here.)
# MAGIC
# MAGIC Safe to re-run: every statement is `IF NOT EXISTS`. The job runs this task first, every time.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
SCHEMA = f"{catalog}.session4_code_first"
SOURCE_PATH = f"/Volumes/{catalog}/session4_practice/raw_files/"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the input exists
# MAGIC We read the same raw files as the pipeline. Notebook `01_Setup_and_Catch_Up` creates that volume and fills it.

# COMMAND ----------

try:
    files = [f.name for f in dbutils.fs.ls(SOURCE_PATH)]
except Exception as e:
    raise RuntimeError(f"{SOURCE_PATH} not found. Run notebook 01_Setup_and_Catch_Up first (Parts A and B).") from e
if not files:
    raise RuntimeError(f"{SOURCE_PATH} is empty. Upload the CSV files (notebook 01, Part B) before running the job.")
print(f"{len(files)} file(s) in {SOURCE_PATH}: {files}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema, checkpoint volume and the SCD Type 1 target
# MAGIC `inventory_current_with_tombstones` keeps deleted (voided) reports as **tombstones** (`is_deleted = true`),
# MAGIC so an older correction that arrives after the void cannot bring the row back.
# MAGIC The view `inventory_current` hides the tombstones. AUTO CDC does the same thing for you, out of sight.

# COMMAND ----------

spark.sql(f"""CREATE SCHEMA IF NOT EXISTS {SCHEMA}
COMMENT 'Added in Session 4. Code-first: the inventory pipeline written as a PySpark Lakeflow Job.'""")

spark.sql(f"""CREATE VOLUME IF NOT EXISTS {SCHEMA}.checkpoints
COMMENT 'Added in Session 4. Streaming checkpoints of the code-first job. Deleted by 99_reset.'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.inventory_current_with_tombstones (
  report_id STRING, franchiseID BIGINT, report_date DATE, product STRING,
  baked_units INT, sold_units INT, wasted_units INT, supplierID BIGINT,
  submitted_at TIMESTAMP, is_deleted BOOLEAN
) COMMENT 'Added in Session 4. SCD Type 1, hand-written MERGE: latest report per key, voids kept as tombstones.'""")

spark.sql(f"""CREATE OR REPLACE VIEW {SCHEMA}.inventory_current
COMMENT 'Added in Session 4. Current report per store, day and product (SCD Type 1), tombstones hidden.'
AS SELECT report_id, franchiseID, report_date, product, baked_units, sold_units, wasted_units, supplierID, submitted_at
FROM {SCHEMA}.inventory_current_with_tombstones
WHERE NOT is_deleted""")

display(spark.sql(f"SHOW TABLES IN {SCHEMA}"))
