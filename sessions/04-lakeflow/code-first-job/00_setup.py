# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 00 · Setup
# MAGIC
# MAGIC **Session 4 · the code-first comparison.** This job does the same work as `../pipeline/inventory_pipeline.sql`,
# MAGIC written as a code-first PySpark Job: notebooks run as a Lakeflow Job. This first task prepares everything the other tasks need.
# MAGIC
# MAGIC - Writes into the shared schemas `bronze`, `silver` and `gold` (created in Session 2; created here if missing).
# MAGIC   Every object of this job ends in `_code_first`, so it never touches the pipeline's tables or Session 2/3's tables.
# MAGIC - Creates a volume `bronze.checkpoints_code_first`. A **checkpoint** is the stream's memory: which files and rows it has already processed.
# MAGIC   The declarative pipeline keeps checkpoints for you. Here we choose where they live, and we must delete them to start over.
# MAGIC - Creates the SCD Type 1 target table up front, because `MERGE INTO` needs an existing table.
# MAGIC   (Task 03 rebuilds `silver.inventory_history_code_first` itself, so it is not created here.)
# MAGIC
# MAGIC Safe to re-run: the schemas, the volume and the table use `IF NOT EXISTS`; only the job's own view
# MAGIC `silver.inventory_current_code_first` is replaced (`CREATE OR REPLACE VIEW`). The job runs this task first, every time.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
SOURCE_PATH = f"/Volumes/{catalog}/bronze/lakeflow_raw/"
CHECKPOINTS = f"{catalog}.bronze.checkpoints_code_first"
CURRENT = f"{catalog}.silver.inventory_current_with_tombstones_code_first"
CURRENT_VIEW = f"{catalog}.silver.inventory_current_code_first"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the input exists
# MAGIC We read the same raw files as the pipeline: the volume `bronze.lakeflow_raw` you created and filled in the Session 4 README
# MAGIC (steps 2-3, in the UI). The optional notebook `01_Setup_and_Catch_Up` can do it for you (Parts A and B).

# COMMAND ----------

try:
    files = [f.name for f in dbutils.fs.ls(SOURCE_PATH)]
except Exception as e:
    raise RuntimeError(f"{SOURCE_PATH} not found. Create the volume bronze.lakeflow_raw first (README step 2).") from e
if not files:
    raise RuntimeError(f"{SOURCE_PATH} is empty. Upload the CSV files (README step 3) before running the job.")
print(f"{len(files)} file(s) in {SOURCE_PATH}: {files}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schemas, checkpoint volume and the SCD Type 1 target
# MAGIC `silver.inventory_current_with_tombstones_code_first` keeps deleted (voided) reports as **tombstones** (`is_deleted = true`),
# MAGIC so an older correction that arrives after the void cannot bring the row back.
# MAGIC The view `silver.inventory_current_code_first` hides the tombstones. AUTO CDC does the same thing for you, out of sight.

# COMMAND ----------

# IF NOT EXISTS only: on a workspace that did Session 2 these schemas already exist, and we leave them as they are.
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

spark.sql(f"""CREATE VOLUME IF NOT EXISTS {CHECKPOINTS}
COMMENT 'Added in Session 4. Streaming checkpoints of the code-first job. Deleted by 99_reset.'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {CURRENT} (
  report_id STRING, franchiseID BIGINT, report_date DATE, product STRING,
  baked_units INT, sold_units INT, wasted_units INT, supplierID BIGINT,
  submitted_at TIMESTAMP, is_deleted BOOLEAN
) COMMENT 'Added in Session 4. SCD Type 1, hand-written MERGE: latest report per key, voids kept as tombstones.'""")

spark.sql(f"""CREATE OR REPLACE VIEW {CURRENT_VIEW}
COMMENT 'Added in Session 4. Current report per store, day and product (SCD Type 1), tombstones hidden.'
AS SELECT report_id, franchiseID, report_date, product, baked_units, sold_units, wasted_units, supplierID, submitted_at
FROM {CURRENT}
WHERE NOT is_deleted""")

display(spark.sql(f"SHOW TABLES IN {catalog}.silver LIKE '*_code_first'"))
