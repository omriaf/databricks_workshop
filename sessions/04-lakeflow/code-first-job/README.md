# Session 4 · Code-first: the same pipeline, written by hand as a PySpark Job

**Optional.** The presenter demos this, usually with a run done before the session. You can download it and try it yourself after the session.

In the session we built one declarative pipeline in about 75 lines of SQL ([`../pipeline/inventory_pipeline.sql`](../pipeline/inventory_pipeline.sql)). This folder does **the same work** with ordinary PySpark notebooks run as a **Lakeflow Job**: Auto Loader, `foreachBatch`, `MERGE INTO`, and tables we create and manage ourselves. The goal is to compare what Lakeflow Spark Declarative Pipelines (SDP) handles for you with what a code-first Job writes explicitly. Each approach has real advantages, listed below.

The job reads the same raw files (`/Volumes/workspace/bronze/lakeflow_raw/`) and writes into the same shared schemas `workspace.bronze`, `workspace.silver` and `workspace.gold`, but **only** to its own objects: every name ends in `_code_first` (`bronze.inventory_code_first`, `silver.inventory_current_code_first`, `gold.waste_by_store_day_code_first`, ...). If your catalog is not `workspace`, you set it once: the job's `catalog` parameter. It never touches the pipeline's tables or Session 2/3's tables (`bronze.transactions`, `silver.transactions`, `gold.sales`, ...), so the two sets of results can be compared side by side.

## Files

| File | Job task | What it does |
|---|---|---|
| [`00_setup.py`](00_setup.py) | `setup` | Checks the raw volume exists. Creates the schemas `bronze` / `silver` / `gold` only if they are missing, the `bronze.checkpoints_code_first` volume, and the SCD Type 1 target table and view. Safe to re-run: schemas, volume and table use `IF NOT EXISTS`; only the job's own view `silver.inventory_current_code_first` is replaced. |
| [`01_bronze_autoloader.py`](01_bronze_autoloader.py) | `bronze_autoloader` | Auto Loader (`cloudFiles`) reads new CSV files with an explicit schema and `_rescued_data`, adds `source_file` and `ingested_at`. `trigger(availableNow=True)`. |
| [`02_silver_quality.py`](02_silver_quality.py) | `silver_quality` | Casts the columns and applies the six rules in code: 4 drop rows, 2 warn. Writes `silver.inventory_code_first` and our own `silver.quality_metrics_code_first` table (one row per rule per micro-batch). |
| [`03_cdc_scd1_scd2.py`](03_cdc_scd1_scd2.py) | `cdc_scd1_scd2` | SCD Type 1 incrementally: `foreachBatch` with a `MERGE` that applies only newer events, with tombstones for voids (`silver.inventory_current_with_tombstones_code_first`, and the view `silver.inventory_current_code_first` without them). SCD Type 2 by a **full rebuild every run** from all silver events (`silver.inventory_history_code_first`, `valid_from` / `valid_to`). |
| [`04_gold.py`](04_gold.py) | `gold` | Rebuilds the three gold tables `gold.waste_by_*_code_first` with `CREATE OR REPLACE TABLE ... AS SELECT`, using the same queries as the pipeline's materialized views, then counts the store-days that break the pipeline's two gold rules (`complete_store_day`, `plausible_waste_rate`). |
| [`99_reset.py`](99_reset.py) | not in the job | Drops **only** the job's `_code_first` tables, its view and the checkpoint volume, one by one, so you can run the demo again. **Never drops a schema**: `bronze` / `silver` / `gold` are shared. Has a `confirm` box. |
| [`job_definition.yaml`](job_definition.yaml) | | The same job as a Declarative Automation Bundles (DABs) resource. For presenters; keep it next to the notebooks (paths are relative to it). Not for pasting into the Jobs UI: attendees use the UI steps below. |
| [`check_equivalence.py`](check_equivalence.py) | | Presenter check, standard library only: the hand-written logic gives the same numbers as the pipeline. |
| [`count_lines.py`](count_lines.py) | | Counts the code lines used in the table below. |

## The job

```
setup ─▶ bronze_autoloader ─▶ silver_quality ─▶ cdc_scd1_scd2 ─▶ gold
 (00)        (01)                 (02)          (03, 2 retries)     (04)
```

Each task waits for the one before it (`depends_on`). The job runs on serverless compute and is started by a **file-arrival trigger** on the raw volume (paused until you turn it on) or by **Run now**. It allows one run at a time, retries the CDC task up to 2 times, and sends an email on failure.

## Run it in Free Edition

Before you start, do steps 2 and 3 of the [Session 4 checklist](../README.md#during-the-session-the-checklist) (create the volume `bronze.lakeflow_raw` and upload the files), so the raw files are in `/Volumes/workspace/bronze/lakeflow_raw/`. The optional notebook `01_Setup_and_Catch_Up` (Parts A and B) does the same. You do not need the pipeline for this job.

**1 · Import the notebooks.** Download the six `.py` files (`00`–`04` and `99`): open each file and click **Download raw file**. In Databricks, create a folder `lakeflow_code_first` in your home folder, then **Import → File** and import the six files into it. Each file opens as a notebook. Its workspace path is `/Workspace/Users/<your email>/lakeflow_code_first/<notebook name>`, for example `/Workspace/Users/<your email>/lakeflow_code_first/01_bronze_autoloader`.

**2 · Create the job.**

1. Click **Jobs & Pipelines** in the left sidebar → **Create** → **Job**. Name it `lakeflow_inventory_code_first`.
2. First task: **Task name** `setup`, **Type** Notebook, **Source** Workspace, **Path** the absolute workspace path of your imported notebook, `/Workspace/Users/<your email>/lakeflow_code_first/00_setup` (pick it with the file browser). Compute is **Serverless**. Click **Create task**.
3. Click **+ Add task → Notebook**: name `bronze_autoloader`, path `/Workspace/Users/<your email>/lakeflow_code_first/01_bronze_autoloader`, **Depends on** `setup`. Click **Create task**.
4. Do the same for `silver_quality` (`…/lakeflow_code_first/02_silver_quality`, depends on `bronze_autoloader`), `cdc_scd1_scd2` (`…/03_cdc_scd1_scd2`, depends on `silver_quality`) and `gold` (`…/04_gold`, depends on `cdc_scd1_scd2`).
5. Open the `cdc_scd1_scd2` task → **Retries** → **Add**: 2 retries, wait 1 minute between them.
6. In the job's right-hand panel: under **Parameters** add `catalog` = `workspace` (change it if your catalog has another name; this one value reaches every notebook's `catalog` box). Under **Job notifications** add your email for **Failure**. Under **Advanced settings**, keep **Maximum concurrent runs** at 1.
7. Optional: **Add trigger → File arrival**, storage location `/Volumes/workspace/bronze/lakeflow_raw/` (use your catalog name instead of `workspace` if it differs). Pause it after the session.

**3 · Run it.** Click **Run now**. Open the run to see the five tasks turn green one by one. Then upload `inventory_batch_3.csv` to the volume (or use the live-drop cell in the optional notebook 01, Part D: delete its first line, `%skip`, then click **Run** on that cell) and run the job again.

**4 · Start over.** Open `99_reset`, set `confirm` to `yes`, and run it. It drops the `_code_first` objects only (never a schema); the next job run reads every file again.

**Free Edition notes.** Jobs run on serverless only; there is no cluster to configure. At most 5 job tasks run at the same time; this job runs one task at a time. Serverless notebooks and jobs only allow the `availableNow` (or deprecated `once`) streaming trigger: each stream processes what is new, then stops. The daily compute allowance applies, so pause the file-arrival trigger after the session. If the pipeline's job `lakeflow_inventory_job` watches the same volume, one upload starts both jobs.

### Expected numbers

The same as the pipeline (from `scripts/verify_and_simulate.py`; checked by `check_equivalence.py`), whatever order Auto Loader reads the files in:

| After | `bronze.inventory_code_first` | `silver.inventory_code_first` | `silver.inventory_current_code_first` | `silver.inventory_history_code_first` (open) | `gold.waste_by_store_day_code_first` | total baked / sold / wasted |
|---|---|---|---|---|---|---|
| Batches 1 + 2 | 1160 | 1156 | 1150 | 1155 (1150) | 193 | 52129 / 48047 / 2930 |
| Batch 3 | 1451 | 1447 | 1439 | 1446 (1439) | 241 | 65254 / 60127 / 3672 |

`silver.quality_metrics_code_first`, summed: `has_product` 1, `non_negative_counts` 1, `waste_within_baked` 1, `not_in_future` 1, `known_store` 1, `counts_add_up` 2. `silver.inventory_current_with_tombstones_code_first` holds one extra row, the voided report, with `is_deleted = true`.

Gold rules, counted by `04_gold.py` like the pipeline's two gold expectations (over every store-day, every run): `complete_store_day` **4** store-days after batches 1 + 2 and **3** after batch 3, `plausible_waste_rate` **0** at both stages.

## What the declarative pipeline handles vs what the code-first Job writes explicitly

| Topic | Declarative pipeline (SDP) | Code-first Job (this folder) |
|---|---|---|
| **Checkpoints** | Created, stored and managed for you. **Full refresh** resets them with the tables. | We choose a path per stream (`bronze.checkpoints_code_first` volume) and must delete checkpoints *and* tables together to start over (`99_reset`). |
| **Schema** | `read_files` infers the column types; tables are created from the query. | We write the schema in 01 and the target-table DDL in 00, and keep the MERGE column lists in step with both. |
| **Order and dependencies** | Worked out from the queries (`FROM STREAM(silver.inventory)`). | We wire 5 tasks with `depends_on`, and each notebook waits for its stream (`awaitTermination`). |
| **Retries** | Built into each pipeline update. | Task retries in the job. They are only safe because every write is idempotent: `txnAppId` / `txnVersion` for appends, a newer-only guard we wrote for the MERGE, and a deterministic history rebuild. |
| **Data quality** | One `CONSTRAINT ... EXPECT` line per rule, on silver rows and on the gold aggregate; counts in the event log and the **Data quality** tab. | We evaluate the rules, filter the rows, and write our own `silver.quality_metrics_code_first` table; the gold rules are a query we display. No built-in UI. |
| **CDC order and deletes** | `AUTO CDC ... SEQUENCE BY submitted_at` (or `SEQUENCE BY STRUCT(...)` for a tie-breaker), `APPLY AS DELETE WHEN ...`. Out-of-order events are handled; tombstones are kept for a configurable time (default 2 days), then cleaned up. | Dedupe in the batch, a `(submitted_at, report_id)` guard in the MERGE, tombstones we keep for ever, and a view to hide them. |
| **SCD Type 2 history** | `STORED AS SCD TYPE 2`: `__START_AT` / `__END_AT` maintained **incrementally**, also when events arrive out of order; `TRACK HISTORY ON` picks which columns create a version. | Rebuilt from **all** silver events every run with `lag` / `lead` and null-safe change detection. Correct for any file order, but every run reads the whole silver table. Doing it incrementally would mean splitting versions and repairing neighbours' `valid_to` in our own code. |
| **Incremental gold** | Materialized views; on serverless they can refresh incrementally. For a view with expectations (here `gold.waste_by_store_day`) the docs differ: the [CREATE MATERIALIZED VIEW](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-materialized-view) page says it is fully refreshed on each update, the [incremental refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh) page says warn expectations can refresh incrementally. | `CREATE OR REPLACE TABLE`: a full recompute on every run. |
| **Lineage and graph** | The pipeline graph shows every table and its row counts; lineage in Unity Catalog. | The job graph shows tasks, not tables. Unity Catalog still records table lineage, but the data flow lives in our code. |
| **Monitoring** | Event log: every update, flow, row count and expectation. | The job's **Runs** page (task status and duration), our `silver.quality_metrics_code_first` table, and whatever we print. |

### Code lines

| | Code lines |
|---|---|
| `pipeline/inventory_pipeline.sql` (the whole pipeline) | **76** |
| Code-first Job, task logic only: the 5 job notebooks (`00` 28 · `01` 33 · `02` 69 · `03` 74 · `04` 44) | **248** (3.3×) |
| Code-first Job, deployable: the 5 notebooks + `job_definition.yaml` (51) | **299** (3.9×) |
| Not counted: `99_reset.py` (22: it drops each `_code_first` object by name, never a schema), and the clicks of the job's UI setup | |

**Method** (`python3 count_lines.py`): for the SQL file, a code line is a non-blank line that does not start with `--`. For the YAML, a non-blank line that does not start with `#`. For the notebooks, Python's tokenizer decides: a line counts if it holds code, so `# MAGIC` markdown, `# COMMAND` separators and `#` comments do not count, and every line of a SQL string inside `spark.sql(...)` does. The notebooks include a few lines that display check results; the pipeline needs none, because the UI shows them. The gold queries are the same in both versions, so most of the difference is in silver (the quality metrics) and the CDC task. The CDC task is short only because it rebuilds the history from scratch; an incremental, out-of-order-safe SCD Type 2 written yourself would be much longer.

### What the hand-written version does better

This is not a strawman, but be precise: SDP is not a closed box either. A pipeline can run custom Python per micro-batch with a **ForEachBatch sink** (`foreach_batch_sink`, Public Preview), for example a `MERGE` into any table or a write to an external system. AUTO CDC has a tie-breaker (`SEQUENCE BY STRUCT(...)`), choice of history columns (`TRACK HISTORY ON`) and a tombstone retention setting. So the real differences are about control, explicitness and orchestration:

- **Every rule is in your code.** Ordering, tie-breaks, what counts as a change, tombstones: you read it, review it and change it in one place, instead of learning what a declarative keyword does. The price is that you also own every bug (see the out-of-order history problem we had to design around).
- **Task-level orchestration.** Each step is its own job task: you see which step failed, retry only that task, set retries and timeouts per task, and *repair* a run from the failed task.
- **Mix any task types.** A job can combine notebooks, SQL, dbt, a pipeline, and other jobs in one graph. Many teams use both: pipelines for the data flow, a job around them for the rest.
- **Step-by-step debugging.** Run one cell at a time on an interactive notebook, look at a temp view, inspect a micro-batch. A pipeline runs as a whole update.
- **Plain Spark skills.** Auto Loader, Structured Streaming, Delta `MERGE` and Jobs work the same in any notebook or script, with no pipeline-specific concepts to learn.

## Known limitations of the hand-written version

These are documented in the notebooks too:

1. **History is a full recompute.** `silver.inventory_history_code_first` is rebuilt from all of silver on every run. That is what makes it correct for any file order, and it is cheap for 1,447 rows, but it gets slower every day for a real table. AUTO CDC updates it incrementally.
2. **Tombstones are never cleaned up.** AUTO CDC removes them after a configurable retention period (default 2 days).
3. **Ties** on `submitted_at` for the same key are broken by `report_id` (highest wins), in both tables. The pipeline sequences by `submitted_at` only, and the Databricks docs require one distinct change per key per sequence value; the session data has no ties (`check_equivalence.py` checks it), so both give the same result. `SEQUENCE BY STRUCT(submitted_at, report_id)` would give the pipeline the same tie-break.
4. **Two steps, not one transaction.** The Type 1 `MERGE` and the Type 2 rebuild commit separately. A failure between them is repaired by the retry, because both are safe to run twice, but for a moment the two tables can disagree.
5. **An exact repeat** of the previous version (same values, including `report_id`) adds no history version by our choice. The session data has none.
6. **NULL in a rule** (a value that did not fit the schema and went to `_rescued_data`) counts as a failure, by our choice.
7. **Gold is a full recompute** every run.
8. **Schema changes** need edits in 00, 01, 02 and 03.

## Presenter checks (no Databricks needed)

```bash
python3 sessions/04-lakeflow/code-first-job/check_equivalence.py   # same numbers as the pipeline, any file order
python3 sessions/04-lakeflow/code-first-job/count_lines.py         # the code-line table above
```

`check_equivalence.py` runs a Python model of the notebooks' logic, not the notebooks themselves. After every job run it compares current, history (version by version), the gold keys and measures (incl. `products_reported`), the gold rule counts, and the quality totals with a model of AUTO CDC, and with the numbers of `scripts/verify_and_simulate.py` whenever files 1 + 2 or 1 + 2 + 3 have been read. Its 16 scenarios, all required to match: the session flow (files 1 + 2 in one micro-batch in either order, then 3), all six file orders with one run per file, the orders 1-2-3, 2-1-3, 3-2-1 and 2-3-1 with one micro-batch per file, 97-row micro-batches, and task retries that replay committed micro-batches. It also checks that the three gold queries in `04_gold.py` are the pipeline's materialized-view queries word for word (joins, names, unknown fallbacks, rounding are therefore the same).

## Learn more

| Topic | Official documentation |
|---|---|
| Auto Loader | [What is Auto Loader?](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/) |
| `foreachBatch` and idempotent writes | [Use foreachBatch to write to arbitrary data sinks](https://docs.databricks.com/aws/en/structured-streaming/foreach) |
| MERGE | [Upsert into a Delta Lake table using merge](https://docs.databricks.com/aws/en/delta/merge) |
| Serverless streaming limits | [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations) |
| Jobs | [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) |
| AUTO CDC (what SDP does instead) | [The AUTO CDC APIs](https://docs.databricks.com/aws/en/ldp/cdc) |
| Custom logic inside a pipeline | [ForEachBatch sinks in pipelines](https://docs.databricks.com/aws/en/ldp/for-each-batch) |
| Job as code | [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) |
