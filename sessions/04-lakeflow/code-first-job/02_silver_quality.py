# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 02 · Silver and data quality, written explicitly
# MAGIC
# MAGIC In the pipeline, six `CONSTRAINT ... EXPECT (...)` lines did three jobs: drop bad rows, keep-and-count warn rows,
# MAGIC and record the numbers in the event log, shown in the **Data quality** tab.
# MAGIC Here there is no Data quality tab. We do all three ourselves:
# MAGIC
# MAGIC 1. evaluate every rule on every row,
# MAGIC 2. keep only rows that pass every **drop** rule (warn rules keep the row),
# MAGIC 3. write a row per rule to our own table `silver.quality_metrics_code_first`, for every micro-batch.
# MAGIC
# MAGIC We use `foreachBatch`: our Python function runs once per micro-batch and may write to more than one table.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
CHECKPOINT = f"/Volumes/{catalog}/bronze/checkpoints_code_first/silver_inventory"
BRONZE = f"{catalog}.bronze.inventory_code_first"
SILVER = f"{catalog}.silver.inventory_code_first"
METRICS = f"{catalog}.silver.quality_metrics_code_first"
# A stable id for idempotent writes (see below). Change it if you ever delete only the checkpoint.
APP_ID = "lakeflow_inventory_code_first.silver.v1"

# COMMAND ----------

# The same typing as the pipeline's silver SELECT.
SILVER_COLUMNS = [
    "CAST(report_id AS STRING) AS report_id",
    "CAST(franchiseID AS BIGINT) AS franchiseID",
    "CAST(report_date AS DATE) AS report_date",
    "NULLIF(TRIM(product), '') AS product",
    "CAST(baked_units AS INT) AS baked_units",
    "CAST(sold_units AS INT) AS sold_units",
    "CAST(wasted_units AS INT) AS wasted_units",
    "CAST(supplierID AS BIGINT) AS supplierID",
    "CAST(submitted_at AS TIMESTAMP) AS submitted_at",
    "UPPER(TRIM(operation)) AS operation",
    "source_file",
    "ingested_at",
]

# The same six rules as the pipeline's expectations: (name, action, condition a good row meets).
RULES = [
    ("has_product", "drop", "product IS NOT NULL"),
    ("non_negative_counts", "drop", "baked_units >= 0 AND sold_units >= 0 AND wasted_units >= 0"),
    ("waste_within_baked", "drop", "wasted_units <= baked_units"),
    ("not_in_future", "drop", "report_date <= current_date()"),
    ("known_store", "warn", "franchiseID BETWEEN 3000000 AND 3000047"),
    ("counts_add_up", "warn", "sold_units + wasted_units <= baked_units"),
]
# Our choice: a rule that cannot be evaluated (the condition is NULL, e.g. a rescued value) counts as failed.
OK_COLUMNS = [f"coalesce({cond}, false) AS _ok_{name}" for name, _, cond in RULES]
KEEP_ROW = " AND ".join(f"_ok_{name}" for name, action, _ in RULES if action == "drop")

# COMMAND ----------


def process_batch(batch_df, batch_id):
    # foreachBatch on serverless runs through Spark Connect: use batch_df.sparkSession, never the outer `spark`.
    checked = batch_df.selectExpr(*SILVER_COLUMNS).selectExpr("*", *OK_COLUMNS, f"{KEEP_ROW} AS _keep")
    ok_cols = [c for c in checked.columns if c.startswith("_ok_") or c == "_keep"]

    # 1 · the rows that pass every drop rule go to silver.
    # txnAppId + txnVersion make the append idempotent: if this batch is retried, Delta skips a write it already committed.
    (checked.filter("_keep").drop(*ok_cols)
        .write.mode("append")
        .option("txnAppId", APP_ID).option("txnVersion", batch_id)
        .saveAsTable(SILVER))

    # 2 · one metrics row per rule: how many rows broke it. This is our "Data quality tab".
    # (This reads the batch a second time. Tiny data; on serverless we do not rely on .cache().)
    stack_args = ", ".join(f"'{name}', '{action}', {name}" for name, action, _ in RULES)
    metrics = (
        checked.selectExpr(
            "count(*) AS input_rows",
            "count_if(_keep) AS output_rows",
            *[f"count_if(NOT _ok_{name}) AS {name}" for name, _, _ in RULES],
        )
        .selectExpr(
            f"CAST({batch_id} AS BIGINT) AS batch_id",
            "current_timestamp() AS processed_at",
            "input_rows",
            "output_rows",
            f"stack({len(RULES)}, {stack_args}) AS (rule, action, failed_records)",
        )
    )
    (metrics.write.mode("append")
        .option("txnAppId", APP_ID + ".metrics").option("txnVersion", batch_id)
        .saveAsTable(METRICS))


# COMMAND ----------

query = (
    spark.readStream.table(BRONZE)
    .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Our hand-made Data quality tab
# MAGIC Expected after batches 1 + 2 (and still after batch 3): `has_product` 1, `non_negative_counts` 1, `waste_within_baked` 1,
# MAGIC `not_in_future` 1, `known_store` 1, `counts_add_up` 2. Silver: 1156 rows after batches 1 + 2, 1447 after batch 3.
# MAGIC
# MAGIC Every rule is evaluated on every input row, so `counts_add_up` also counts R000035, which a drop rule already removed.

# COMMAND ----------

display(spark.sql(f"""
SELECT rule, action, SUM(failed_records) AS failed_records, SUM(input_rows) AS rows_checked, COUNT(*) AS micro_batches
FROM {METRICS} GROUP BY rule, action ORDER BY action, rule"""))
display(spark.sql(f"SELECT count(*) AS silver_rows FROM {SILVER}"))
