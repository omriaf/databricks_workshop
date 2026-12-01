# Session 4 · The hard way: the same pipeline, built by hand

**Optional.** The presenter demos this, usually with a run done before the session. You can download it and try it yourself after the session.

In the session we built one declarative pipeline in about 70 lines of SQL ([`../pipeline/inventory_pipeline.sql`](../pipeline/inventory_pipeline.sql)). This folder does **the same work** with ordinary PySpark notebooks run as a **Lakeflow Job**: Auto Loader, `foreachBatch`, `MERGE INTO`, and tables we create and manage ourselves. The goal is to see what Lakeflow Spark Declarative Pipelines (SDP) did for us. The hand-written way also has real advantages, listed below.

The job reads the same raw files (`/Volumes/workspace/session4_practice/raw_files/`) and writes **only** to its own schema, `workspace.session4_hard_way`. It never touches `session4_practice` or the pipeline's tables, so the two sets of results can be compared side by side.

## Files

| File | Job task | What it does |
|---|---|---|
| [`00_setup.py`](00_setup.py) | `setup` | Checks the raw volume exists. Creates the schema, the `checkpoints` volume, and the CDC target tables and view. Safe to re-run. |
| [`01_bronze_autoloader.py`](01_bronze_autoloader.py) | `bronze_autoloader` | Auto Loader (`cloudFiles`) reads new CSV files with an explicit schema and `_rescued_data`, adds `source_file` and `ingested_at`. `trigger(availableNow=True)`. |
| [`02_silver_quality.py`](02_silver_quality.py) | `silver_quality` | Casts the columns and applies the six rules by hand: 4 drop rows, 2 warn. Writes `silver_inventory` and our own `quality_metrics` table (one row per rule per micro-batch). |
| [`03_cdc_scd1_scd2.py`](03_cdc_scd1_scd2.py) | `cdc_scd1_scd2` | `foreachBatch` with two `MERGE`s: SCD Type 1 (`inventory_current`, with tombstones for voids) and SCD Type 2 (`inventory_history`, `valid_from` / `valid_to`). Late events go to `cdc_late_events`. |
| [`04_gold.py`](04_gold.py) | `gold` | Rebuilds the three gold tables with `CREATE OR REPLACE TABLE ... AS SELECT`, using the same queries as the pipeline's materialized views. |
| [`99_reset.py`](99_reset.py) | not in the job | Drops the schema `session4_hard_way`, including the checkpoints, so you can run the demo again. Has a `confirm` box. |
| [`job_definition.yaml`](job_definition.yaml) | | The same job as code (Jobs YAML / Declarative Automation Bundles). For presenters; attendees use the UI steps below. |
| [`check_equivalence.py`](check_equivalence.py) | | Presenter check, standard library only: the hand-written logic gives the same numbers as the pipeline. |
| [`count_lines.py`](count_lines.py) | | Counts the code lines used in the table below. |

## The job

```
setup ─▶ bronze_autoloader ─▶ silver_quality ─▶ cdc_scd1_scd2 ─▶ gold
 (00)        (01)                 (02)          (03, 2 retries)     (04)
```

Each task waits for the one before it (`depends_on`). The job runs on serverless compute and is started by a **file-arrival trigger** on the raw volume (paused until you turn it on) or by **Run now**. It allows one run at a time, retries the CDC task up to 2 times, and sends an email on failure.

## Run it in Free Edition

Before you start, run notebook `01_Setup_and_Catch_Up` Parts A and B, so the raw files are in `/Volumes/workspace/session4_practice/raw_files/`. You do not need the pipeline for this job.

**1 · Import the notebooks.** Download the six `.py` files (`00`–`04` and `99`): open each on GitHub and click **Download raw file**. In Databricks click **Workspace → Import → File** and import them into one folder. Each file opens as a notebook.

**2 · Create the job.**

1. Click **Jobs & Pipelines** in the left sidebar → **Create** → **Job**. Name it `session4_hard_way_job`.
2. First task: **Task name** `setup`, **Type** Notebook, **Source** Workspace, **Path** your `00_setup` notebook. Compute is **Serverless**. Click **Create task**.
3. Click **+ Add task → Notebook**: name `bronze_autoloader`, path `01_bronze_autoloader`, **Depends on** `setup`. Click **Create task**.
4. Do the same for `silver_quality` (`02_silver_quality`, depends on `bronze_autoloader`), `cdc_scd1_scd2` (`03_cdc_scd1_scd2`, depends on `silver_quality`) and `gold` (`04_gold`, depends on `cdc_scd1_scd2`).
5. Open the `cdc_scd1_scd2` task → **Retries** → **Add**: 2 retries, wait 1 minute between them.
6. In the job's right-hand panel: under **Parameters** add `catalog` = `workspace` (change it if your catalog has another name). Under **Job notifications** add your email for **Failure**. Under **Advanced settings**, keep **Maximum concurrent runs** at 1.
7. Optional: **Add trigger → File arrival**, storage location `/Volumes/workspace/session4_practice/raw_files/`. Pause it after the session.

**3 · Run it.** Click **Run now**. Open the run to see the five tasks turn green one by one. Then upload `inventory_batch_3.csv` (or run the catch-up cell for batch 3 in notebook 01) and run the job again.

**4 · Start over.** Open `99_reset`, set `confirm` to `yes`, and run it. The next job run reads every file again.

**Free Edition notes.** Jobs run on serverless only; there is no cluster to configure. At most 5 job tasks run at the same time; this job runs one task at a time. Serverless notebooks and jobs only allow the `availableNow` (or deprecated `once`) streaming trigger: each stream processes what is new, then stops. The daily compute allowance applies, so pause the file-arrival trigger after the session. If the pipeline's job from notebook 02 watches the same volume, one upload starts both jobs.

### Expected numbers

The same as the pipeline (from `scripts/verify_and_simulate.py`; checked by `check_equivalence.py`):

| After | bronze | silver | `inventory_current` | `inventory_history` (open) | `gold_waste_by_store_day` | total baked / sold / wasted |
|---|---|---|---|---|---|---|
| Batches 1 + 2 | 1160 | 1156 | 1150 | 1155 (1150) | 193 | 52129 / 48047 / 2930 |
| Batch 3 | 1451 | 1447 | 1439 | 1446 (1439) | 241 | 65254 / 60127 / 3672 |

`quality_metrics`, summed: `has_product` 1, `non_negative_counts` 1, `waste_within_baked` 1, `not_in_future` 1, `known_store` 1, `counts_add_up` 2. `inventory_current_with_tombstones` holds one extra row, the voided report, with `is_deleted = true`.

## What SDP did for you, and what you wrote by hand

| Topic | Declarative pipeline (SDP) | The hard way (this job) |
|---|---|---|
| **Checkpoints** | Created, stored and managed for you. **Full refresh** resets them with the tables. | We choose a path per stream (`checkpoints` volume) and must delete checkpoints *and* tables together to start over (`99_reset`). |
| **Schema** | `read_files` infers the column types; tables are created from the query. | We write the schema in 01 and the target-table DDL in 00, and keep the MERGE column lists in step with both. |
| **Order and dependencies** | Worked out from the queries (`FROM STREAM(silver_inventory)`). | We wire 5 tasks with `depends_on`, and each notebook waits for its stream (`awaitTermination`). |
| **Retries** | Built into each pipeline update. | Task retries in the job. They are only safe because every write is idempotent: `txnAppId` / `txnVersion` for appends, and ordering guards we wrote for the MERGEs. |
| **Data quality** | One `CONSTRAINT ... EXPECT` line per rule; counts in the event log and the **Data quality** tab. | We evaluate the rules, filter the rows, and write our own `quality_metrics` table. No built-in UI. |
| **CDC order and deletes** | `AUTO CDC ... SEQUENCE BY submitted_at`, `APPLY AS DELETE WHEN ...`. Late, out-of-order events are handled; tombstones are kept for a while, then cleaned up. | Dedupe in the batch, a `submitted_at` guard in the MERGE, tombstones we keep for ever, and a view to hide them. |
| **SCD Type 2 history** | `STORED AS SCD TYPE 2`: `__START_AT` / `__END_AT` maintained, also when events arrive out of order. | A per-key timeline with `lag` / `lead`, null-safe change detection and a close-and-insert MERGE. An older event that arrives after a newer one is parked in `cdc_late_events`, not inserted. |
| **Incremental gold** | Materialized views; on serverless they can refresh incrementally. | `CREATE OR REPLACE TABLE`: a full recompute on every run. |
| **Lineage and graph** | The pipeline graph shows every table and its row counts; lineage in Unity Catalog. | The job graph shows tasks, not tables. Unity Catalog still records table lineage, but the data flow lives in our code. |
| **Monitoring** | Event log: every update, flow, row count and expectation. | The job's **Runs** page (task status and duration), our `quality_metrics` and `cdc_late_events` tables, and whatever we print. |

### Code lines

| | Code lines |
|---|---|
| `pipeline/inventory_pipeline.sql` (the whole pipeline) | **72** |
| Hard way, the 5 job tasks (`00` 31 · `01` 34 · `02` 68 · `03` 112 · `04` 33) | **278** (3.9×) |
| Not counted: `99_reset.py` (8), `job_definition.yaml`, the job's UI setup | |

**Method** (`python3 count_lines.py`): for the SQL file, a code line is a non-blank line that does not start with `--`. For the notebooks, Python's tokenizer decides: a line counts if it holds code, so `# MAGIC` markdown, `# COMMAND` separators and `#` comments do not count, and every line of a SQL string inside `spark.sql(...)` does. The notebooks include a few lines that display check results; the pipeline needs none, because the UI shows them. The gold queries are the same in both versions, so most of the difference is in the CDC task.

### What the hand-written version does better

This is not a strawman. There are good reasons to write it this way:

- **Full control.** You decide the tie-breaker for equal timestamps, what counts as a change, how long tombstones live, and what happens to late events (here: parked in a table you can query).
- **Any logic and side effects.** A `foreachBatch` function can call an API, send an alert, write several tables in one step, or run Python libraries on each micro-batch.
- **Any sink.** Write to tables, files, a message queue or an external database. A pipeline writes to its own tables and supported sinks.
- **Step-by-step debugging.** Run one cell at a time, look at a temp view, or re-run only the failed task from the job's run page.
- **Plain building blocks.** The same Auto Loader, Delta `MERGE` and Jobs features work in any notebook or script, with no pipeline-specific concepts.
- **Mix any task types.** A job can combine notebooks, SQL, dbt, a pipeline, and other jobs in one graph. Many teams use both: pipelines for the data flow, a job around them for the rest.

## Known limitations of the hand-written version

These are documented in the notebooks too:

1. **Out-of-order history.** If an older event arrives after a newer one was already stored for the same key, SCD Type 1 is still correct. SCD Type 2 cannot insert the event in the middle of the history, so it is parked in `cdc_late_events`. `check_equivalence.py` shows this when batch 3 is processed before batch 2: 2 events parked, 1444 history rows instead of 1446. AUTO CDC would re-order them.
2. **Tombstones are never cleaned up.** AUTO CDC removes them after a retention period.
3. **A void for a report never seen** leaves a tombstone in Type 1 and nothing in Type 2. An older UPSERT that arrives later for that key appears in Type 2 only.
4. **Ties** on `submitted_at` for the same key are broken by `report_id` (highest wins).
5. **Two MERGEs, not one transaction.** Type 1 and Type 2 commit separately. A failure between them is repaired by the retry, because both are idempotent, but for a moment the two tables can disagree.
6. **NULL in a rule** (a value that did not fit the schema and went to `_rescued_data`) counts as a failure, by our choice.
7. **Gold is a full recompute** every run.
8. **Schema changes** need edits in 00, 01, 02 and 03.

## Presenter checks (no Databricks needed)

```bash
python3 sessions/04-lakeflow/hard-way/check_equivalence.py   # same numbers as the pipeline, batch by batch
python3 sessions/04-lakeflow/hard-way/count_lines.py         # the code-line table above
```

`check_equivalence.py` runs a Python model of the notebooks' logic, not the notebooks themselves. Its scenarios: the session flow (files 1 + 2 in one micro-batch, then 3), one file per micro-batch, 15 micro-batches of 97 rows, every micro-batch replayed (task retries), and files out of order. All of them give the pipeline's numbers, except the documented SCD Type 2 difference in the out-of-order case.

## Learn more

| Topic | Official documentation |
|---|---|
| Auto Loader | [What is Auto Loader?](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/) |
| `foreachBatch` and idempotent writes | [Use foreachBatch to write to arbitrary data sinks](https://docs.databricks.com/aws/en/structured-streaming/foreach) |
| MERGE | [Upsert into a Delta Lake table using merge](https://docs.databricks.com/aws/en/delta/merge) |
| Serverless streaming limits | [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations) |
| Jobs | [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) |
| AUTO CDC (what SDP does instead) | [The AUTO CDC APIs](https://docs.databricks.com/aws/en/ldp/cdc) |
