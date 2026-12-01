# Databricks notebook source
# MAGIC %md
# MAGIC # Hard way · 03 · Corrections and voids (CDC), SCD Type 1 and Type 2, by hand
# MAGIC
# MAGIC In the pipeline this was two `AUTO CDC INTO ... KEYS (...) SEQUENCE BY submitted_at` flows, about 8 lines each.
# MAGIC Here we write what AUTO CDC does for us, in one `foreachBatch` function that runs for every micro-batch of silver:
# MAGIC
# MAGIC | Step | What we must handle ourselves |
# MAGIC | --- | --- |
# MAGIC | Dedupe | A micro-batch can hold several versions of the same report. Keep the newest (`submitted_at`) for Type 1. |
# MAGIC | Order | Apply a change only if it is **newer** than what is stored, so a late, older event cannot undo a correction. |
# MAGIC | Deletes | A void becomes a **tombstone** (`is_deleted = true`), so an older event that arrives later cannot bring it back. |
# MAGIC | Type 2 | Close the open version (`valid_to`), insert the new one(s), several changes per key in one batch included. |
# MAGIC | Change detection | Null-safe (`<=>`): an UPSERT identical to the current version does not create a new version. |
# MAGIC | Retries | The job retries this task. Every step must be safe to run twice for the same micro-batch. |
# MAGIC
# MAGIC **Retry safety.** `MERGE` has no built-in "already done" marker like `txnVersion` for appends. Both merges are made
# MAGIC idempotent by their own logic: Type 1 applies only strictly newer events, and Type 2 skips events at or before the
# MAGIC newest timestamp already stored for the key. A replayed micro-batch therefore changes nothing.
# MAGIC
# MAGIC **What this still does NOT do, and AUTO CDC does:**
# MAGIC - **Out-of-order history.** If an older event arrives *after* a newer one was stored, Type 1 is still correct (it is
# MAGIC   ignored), but Type 2 cannot insert it in the middle of the history. We park it in `cdc_late_events` instead.
# MAGIC   AUTO CDC re-orders the history for you.
# MAGIC - **Tombstone clean-up.** Our tombstones stay for ever. AUTO CDC keeps them for a limited time, then removes them.
# MAGIC - **A void for a report we never saw** leaves a tombstone in Type 1 but no trace in Type 2. An older UPSERT that
# MAGIC   arrives later for that key would then appear in Type 2 only.
# MAGIC - **Two events with the same key and the same `submitted_at`.** We break the tie by `report_id` (highest wins).
# MAGIC - **Schema changes.** A new column in the files needs code changes here, in 00_setup, and in the MERGE column lists.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
SCHEMA = f"{catalog}.session4_hard_way"
CHECKPOINT = f"/Volumes/{catalog}/session4_hard_way/checkpoints/cdc"
SILVER = f"{SCHEMA}.silver_inventory"
CURRENT = f"{SCHEMA}.inventory_current_with_tombstones"
HISTORY = f"{SCHEMA}.inventory_history"
LATE = f"{SCHEMA}.cdc_late_events"
APP_ID = "session4_hard_way.cdc.v1"

KEYS = ["franchiseID", "report_date", "product"]
VALUES = ["report_id", "baked_units", "sold_units", "wasted_units", "supplierID"]  # COLUMNS * EXCEPT (...)


def same_key(a, b):
    """Null-safe key match, e.g. "t.franchiseID <=> s.franchiseID AND ..."."""
    return " AND ".join(f"{a}.{k} <=> {b}.{k}" for k in KEYS)


KEY_LIST = ", ".join(KEYS)
COLS = ", ".join(KEYS + VALUES)
ORDER = "ORDER BY submitted_at, report_id"  # SEQUENCE BY submitted_at, ties broken by report_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 1: one MERGE, guarded by `submitted_at`

# COMMAND ----------

SCD1_MERGE = f"""
MERGE INTO {CURRENT} t
USING (
  SELECT * FROM cdc_events
  QUALIFY row_number() OVER (PARTITION BY {KEY_LIST} ORDER BY submitted_at DESC, report_id DESC) = 1
) s
ON {same_key('t', 's')}
WHEN MATCHED AND s.submitted_at > t.submitted_at THEN UPDATE SET
  {", ".join(f"{c} = s.{c}" for c in VALUES)},
  submitted_at = s.submitted_at,
  is_deleted = (s.operation = 'DELETE')
WHEN NOT MATCHED THEN INSERT ({COLS}, submitted_at, is_deleted)
  VALUES ({", ".join("s." + c for c in KEYS + VALUES)}, s.submitted_at, s.operation = 'DELETE')
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2: plan the versions, then one MERGE
# MAGIC For each key in the batch we build a small timeline: the stored open version (if any), then the new events in order.
# MAGIC `lead()` gives each version its `valid_to`: the time of the next change of that key. A DELETE closes the version before it.

# COMMAND ----------

# The newest timestamp already stored per key: anything at or before it is "late" (or a replay of this batch).
SCD2_WATERMARK = f"""
CREATE OR REPLACE TEMP VIEW scd2_watermark AS
SELECT h.franchiseID, h.report_date, h.product, max(coalesce(h.valid_to, h.valid_from)) AS high_watermark
FROM {HISTORY} h
WHERE EXISTS (SELECT 1 FROM cdc_events e WHERE {same_key('h', 'e')})
GROUP BY h.franchiseID, h.report_date, h.product
"""

LATE_EVENTS = f"""
SELECT e.*, w.high_watermark
FROM cdc_events e JOIN scd2_watermark w ON {same_key('e', 'w')}
WHERE e.submitted_at <= w.high_watermark
"""

UNCHANGED = " AND ".join(f"{c} <=> prev_{c}" for c in VALUES)  # null-safe change detection
SCD2_PLAN = f"""
CREATE OR REPLACE TEMP VIEW scd2_plan AS
WITH fresh AS (
  SELECT e.* FROM cdc_events e LEFT JOIN scd2_watermark w ON {same_key('e', 'w')}
  WHERE w.high_watermark IS NULL OR e.submitted_at > w.high_watermark
),
timeline AS (
  SELECT {COLS}, submitted_at, operation, false AS is_stored FROM fresh
  UNION ALL
  SELECT {", ".join("h." + c for c in KEYS + VALUES)}, h.valid_from, 'UPSERT', true
  FROM {HISTORY} h
  WHERE h.valid_to IS NULL AND EXISTS (SELECT 1 FROM fresh f WHERE {same_key('h', 'f')})
),
compared AS (
  SELECT *, lag(operation) OVER w AS prev_operation,
    {", ".join(f"lag({c}) OVER w AS prev_{c}" for c in VALUES)}
  FROM timeline
  WINDOW w AS (PARTITION BY {KEY_LIST} {ORDER})
),
changes AS (  -- drop an UPSERT that repeats the version before it exactly
  SELECT * FROM compared
  WHERE NOT (operation = 'UPSERT' AND prev_operation <=> 'UPSERT' AND {UNCHANGED})
)
SELECT *, lead(submitted_at) OVER (PARTITION BY {KEY_LIST} {ORDER}) AS next_change_at
FROM changes
"""

SCD2_MERGE = f"""
MERGE INTO {HISTORY} t
USING (
  SELECT *, 'close' AS action FROM scd2_plan WHERE is_stored AND next_change_at IS NOT NULL
  UNION ALL
  SELECT *, 'insert' AS action FROM scd2_plan WHERE NOT is_stored AND operation = 'UPSERT'
) s
ON s.action = 'close' AND t.valid_to IS NULL AND {same_key('t', 's')}
WHEN MATCHED THEN UPDATE SET valid_to = s.next_change_at
WHEN NOT MATCHED AND s.action = 'insert' THEN INSERT ({COLS}, submitted_at, valid_from, valid_to)
  VALUES ({", ".join("s." + c for c in KEYS + VALUES)}, s.submitted_at, s.submitted_at, s.next_change_at)
"""

# COMMAND ----------


def apply_changes(batch_df, batch_id):
    session = batch_df.sparkSession  # Spark Connect: use the batch's session inside foreachBatch
    batch_df.select(*KEYS, *VALUES, "submitted_at", "operation").createOrReplaceTempView("cdc_events")

    # 1 · Type 1. Safe to replay: an event that is not strictly newer changes nothing.
    session.sql(SCD1_MERGE)

    # 2 · Park late events that Type 2 cannot place (before the Type 2 merge moves the watermark).
    session.sql(SCD2_WATERMARK)
    (session.sql(LATE_EVENTS).selectExpr("*", f"CAST({batch_id} AS BIGINT) AS batch_id", "current_timestamp() AS parked_at")
        .write.mode("append")
        .option("txnAppId", APP_ID + ".late").option("txnVersion", batch_id)
        .saveAsTable(LATE))

    # 3 · Type 2. Safe to replay: after it commits, every event of this batch is at or before the watermark.
    session.sql(SCD2_PLAN)
    session.sql(SCD2_MERGE)


# COMMAND ----------

query = (
    spark.readStream.table(SILVER)
    .writeStream
    .foreachBatch(apply_changes)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check
# MAGIC Expected after batches 1 + 2: `inventory_current` 1150 rows, `inventory_history` 1155 rows (1150 open).
# MAGIC After batch 3: 1439 and 1446 (1439 open). The same numbers as the pipeline.
# MAGIC The story key (Tokyo Treats, 2026-11-24, Golden Gate Ginger) has 2 versions, then 3 after batch 3.

# COMMAND ----------

display(spark.sql(f"""
SELECT (SELECT count(*) FROM {SCHEMA}.inventory_current) AS current_rows,
       (SELECT count_if(is_deleted) FROM {CURRENT}) AS tombstones,
       (SELECT count(*) FROM {HISTORY}) AS history_rows,
       (SELECT count_if(valid_to IS NULL) FROM {HISTORY}) AS open_versions,
       (SELECT count(*) FROM {LATE}) AS late_events_parked"""))

display(spark.sql(f"""
SELECT report_id, sold_units, wasted_units, valid_from, valid_to FROM {HISTORY}
WHERE franchiseID = 3000001 AND report_date = '2026-11-24' AND product = 'Golden Gate Ginger'
ORDER BY valid_from"""))
