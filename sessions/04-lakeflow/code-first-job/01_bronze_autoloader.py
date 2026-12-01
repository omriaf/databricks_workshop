# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 01 · Bronze with Auto Loader
# MAGIC
# MAGIC In the pipeline this was one statement: `CREATE OR REFRESH STREAMING TABLE bronze_inventory AS SELECT ... FROM STREAM read_files(...)`.
# MAGIC Here we write the stream ourselves with **Auto Loader** (`cloudFiles`), and we choose:
# MAGIC
# MAGIC - the **schema** (the pipeline inferred it; here we spell it out, and values that do not fit go to `_rescued_data`),
# MAGIC - the **checkpoint** location (the pipeline picked one for us),
# MAGIC - the **trigger**. Serverless notebooks and jobs support only `availableNow` (or the deprecated `once`):
# MAGIC   process every new file, then stop. Like a triggered pipeline update.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
SCHEMA = f"{catalog}.session4_code_first"
SOURCE_PATH = f"/Volumes/{catalog}/session4_practice/raw_files/"
CHECKPOINT = f"/Volumes/{catalog}/session4_code_first/checkpoints/bronze_inventory"
BRONZE = f"{SCHEMA}.bronze_inventory"

# COMMAND ----------

# The columns of the CSV files, in file order. read_files inferred these types; we must write them down.
RAW_SCHEMA = """
  report_id STRING, franchiseID BIGINT, report_date DATE, product STRING,
  baked_units INT, sold_units INT, wasted_units INT, supplierID BIGINT,
  submitted_at TIMESTAMP, operation STRING
"""

raw = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .option("rescuedDataColumn", "_rescued_data")  # a value that does not match the schema is kept here, not lost
    .schema(RAW_SCHEMA)
    .load(SOURCE_PATH)
)

bronze = raw.selectExpr(
    "*",
    "_metadata.file_name AS source_file",  # which file the row came from
    "current_timestamp() AS ingested_at",  # when this job read it
)

# COMMAND ----------

query = (
    bronze.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(BRONZE)
)
query.awaitTermination()  # wait, so the next job task starts only after bronze is written

# COMMAND ----------

# MAGIC %md
# MAGIC ## What happened
# MAGIC Run this task twice: the counts stay the same, because the checkpoint remembers the files it already read.
# MAGIC Expected after batches 1 + 2: 578 + 582 = 1160 rows. After batch 3: 1451.

# COMMAND ----------

display(spark.sql(f"SELECT source_file, count(*) AS rows FROM {BRONZE} GROUP BY source_file ORDER BY source_file"))
