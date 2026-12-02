# Databricks notebook source
# MAGIC %md
# MAGIC # Code-first Job · 03 · Corrections and voids (CDC), SCD Type 1 and Type 2, written explicitly
# MAGIC
# MAGIC In the pipeline this was two `AUTO CDC INTO ... KEYS (...) SEQUENCE BY submitted_at` flows, about 8 lines each.
# MAGIC AUTO CDC keeps both tables up to date **incrementally**, and gets the result right even when files arrive out of order.
# MAGIC In code we do it in two different ways, because the two tables need different amounts of work:
# MAGIC
# MAGIC | Table | How we build it | Order of the files |
# MAGIC | --- | --- | --- |
# MAGIC | `silver.inventory_current_code_first` (Type 1) | Incremental: a `MERGE` per micro-batch (`foreachBatch`) that applies a change only if it is **newer** than what is stored. Voids are kept as **tombstones**. | Any order gives the same result: the newest event per key always wins. |
# MAGIC | `silver.inventory_history_code_first` (Type 2) | **Full recompute every run**: rebuild every version of every key from *all* silver events, with window functions. | Any order gives the same result, because we look at all events at once. |
# MAGIC
# MAGIC **Why not update the history incrementally too?** A late, older event belongs in the *middle* of a key's history:
# MAGIC it must split an existing version in two and fix the `valid_to` of its neighbours. That is exactly the work AUTO CDC
# MAGIC does for you. Writing it yourself is long and easy to get wrong, so we trade cost for correctness: this task reads all
# MAGIC of silver every run. Fine for 1,447 rows; for a large table it gets slower and more expensive every day.
# MAGIC
# MAGIC **Sequence.** We order events by `submitted_at`, and break a tie between two events of the same key with the same
# MAGIC `submitted_at` by `report_id` (highest wins), in both tables. The pipeline uses `SEQUENCE BY submitted_at` only. The
# MAGIC session data has no such ties (`check_equivalence.py` checks this), so both give the same result here. To make the
# MAGIC pipeline break ties the same way you could write `SEQUENCE BY STRUCT(submitted_at, report_id)`.
# MAGIC
# MAGIC **Retries.** The job retries this task. Both steps are safe to run twice: the Type 1 `MERGE` changes nothing for an
# MAGIC event that is not strictly newer, and the Type 2 rebuild always gives the same table for the same silver rows.
# MAGIC
# MAGIC **What this still does NOT do, and AUTO CDC does:**
# MAGIC - **Incremental history.** Our Type 2 table is rebuilt from scratch every run (see above).
# MAGIC - **Tombstone clean-up.** Our tombstones stay for ever. AUTO CDC keeps them for a configurable time, then removes them.
# MAGIC - **Schema changes.** A new column in the files needs code changes here, in 00_setup, and in the MERGE column lists.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
CHECKPOINT = f"/Volumes/{catalog}/bronze/checkpoints_code_first/cdc"
SILVER = f"{catalog}.silver.inventory_code_first"
CURRENT = f"{catalog}.silver.inventory_current_with_tombstones_code_first"
CURRENT_VIEW = f"{catalog}.silver.inventory_current_code_first"
HISTORY = f"{catalog}.silver.inventory_history_code_first"

KEYS = ["franchiseID", "report_date", "product"]
VALUES = ["report_id", "baked_units", "sold_units", "wasted_units", "supplierID"]  # COLUMNS * EXCEPT (...)
KEY_LIST = ", ".join(KEYS)
COLS = ", ".join(KEYS + VALUES)
SEQUENCE = "submitted_at, report_id"  # the order of events per key; see "Sequence" above

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 1: one MERGE per micro-batch, guarded by the sequence
# MAGIC 1. A micro-batch can hold several versions of the same report: keep only the newest one per key.
# MAGIC 2. Apply it only if it is newer than the stored row. An older event that arrives late changes nothing.
# MAGIC 3. A void (`DELETE`) does not remove the row: it marks it `is_deleted = true` (a tombstone). Otherwise an older
# MAGIC    correction that arrives after the void would bring the report back. The view `silver.inventory_current_code_first` hides tombstones.

# COMMAND ----------

SCD1_MERGE = f"""
MERGE INTO {CURRENT} t
USING (
  SELECT * FROM cdc_events
  QUALIFY row_number() OVER (PARTITION BY {KEY_LIST} ORDER BY submitted_at DESC, report_id DESC) = 1
) s
ON {" AND ".join(f"t.{k} <=> s.{k}" for k in KEYS)}
WHEN MATCHED AND (s.submitted_at > t.submitted_at
                  OR (s.submitted_at = t.submitted_at AND s.report_id > t.report_id)) THEN UPDATE SET
  {", ".join(f"{c} = s.{c}" for c in VALUES)},
  submitted_at = s.submitted_at,
  is_deleted = (s.operation = 'DELETE')
WHEN NOT MATCHED THEN INSERT ({COLS}, submitted_at, is_deleted)
  VALUES ({", ".join("s." + c for c in KEYS + VALUES)}, s.submitted_at, s.operation = 'DELETE')
"""


def apply_scd1(batch_df, batch_id):
    session = batch_df.sparkSession  # Spark Connect: use the batch's session inside foreachBatch, never the outer `spark`
    batch_df.select(*KEYS, *VALUES, "submitted_at", "operation").createOrReplaceTempView("cdc_events")
    session.sql(SCD1_MERGE)


query = (
    spark.readStream.table(SILVER)
    .writeStream
    .foreachBatch(apply_scd1)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2: rebuild the whole history from all silver events
# MAGIC Per key, in sequence order:
# MAGIC 1. `lag()` compares each event with the one before it. An UPSERT that repeats the previous version exactly
# MAGIC    (null-safe `<=>` on every stored column) is not a change, so it adds no version. (This never happens in the session data.)
# MAGIC 2. `lead()` gives each version its `valid_to`: the time of the next change of that key. A `DELETE` closes the version
# MAGIC    before it and adds no version of its own. The newest version of a key that was not voided stays open (`valid_to` is NULL).
# MAGIC
# MAGIC `CREATE OR REPLACE TABLE` keeps the Delta table history, so earlier versions of the table are still there for time travel.

# COMMAND ----------

UNCHANGED = " AND ".join(f"{c} <=> prev_{c}" for c in VALUES)
SCD2_REBUILD = f"""
CREATE OR REPLACE TABLE {HISTORY}
COMMENT 'Added in Session 4. SCD Type 2, hand-written rebuild: every version, valid_from / valid_to (the pipeline calls them __START_AT / __END_AT). Rebuilt every run.'
AS
WITH compared AS (
  SELECT {COLS}, submitted_at, operation,
    lag(operation) OVER w AS prev_operation,
    {", ".join(f"lag({c}) OVER w AS prev_{c}" for c in VALUES)}
  FROM {SILVER}
  WINDOW w AS (PARTITION BY {KEY_LIST} ORDER BY {SEQUENCE})
),
changes AS (
  SELECT * FROM compared
  WHERE NOT (operation = 'UPSERT' AND prev_operation <=> 'UPSERT' AND {UNCHANGED})
),
versions AS (
  SELECT *, lead(submitted_at) OVER (PARTITION BY {KEY_LIST} ORDER BY {SEQUENCE}) AS valid_to
  FROM changes
)
SELECT {COLS}, submitted_at, submitted_at AS valid_from, valid_to
FROM versions
WHERE operation = 'UPSERT'
"""
spark.sql(SCD2_REBUILD)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check
# MAGIC Expected after batches 1 + 2: `inventory_current_code_first` 1150 rows, `inventory_history_code_first` 1155 rows (1150 open).
# MAGIC After batch 3: 1439 and 1446 (1439 open). The same numbers as the pipeline, whatever order the files were read in.
# MAGIC The story key (Tokyo Treats, 2026-11-24, Golden Gate Ginger) has 2 versions, then 3 after batch 3.

# COMMAND ----------

display(spark.sql(f"""
SELECT (SELECT count(*) FROM {CURRENT_VIEW}) AS current_rows,
       (SELECT count_if(is_deleted) FROM {CURRENT}) AS tombstones,
       (SELECT count(*) FROM {HISTORY}) AS history_rows,
       (SELECT count_if(valid_to IS NULL) FROM {HISTORY}) AS open_versions"""))

display(spark.sql(f"""
SELECT report_id, sold_units, wasted_units, valid_from, valid_to FROM {HISTORY}
WHERE franchiseID = 3000001 AND report_date = '2026-11-24' AND product = 'Golden Gate Ginger'
ORDER BY valid_from"""))
