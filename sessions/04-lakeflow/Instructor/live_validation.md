# Session 4 · live validation, 1 December 2026

> **Names changed on 2 December 2026.** Session 4 now writes into the series' shared `bronze` / `silver` / `gold`
> schemas instead of its own `session4_*` schemas. The entries below are history and keep the **old** names:
> `session4_practice.raw_files` → `bronze.lakeflow_raw`; `bronze_inventory` → `bronze.inventory`; `silver_inventory` →
> `silver.inventory`; `inventory_current` / `inventory_history` → `silver.inventory_current` / `silver.inventory_history`;
> `gold_waste_by_*` → `gold.waste_by_*`; `waste_alerts` → `gold.waste_alerts`; `gold_sell_through_by_city` →
> `gold.sell_through_by_city`; pipeline `session4_inventory` → `lakeflow_inventory`; job `session4_inventory_job` →
> `lakeflow_inventory_job`; dashboard `04_Waste_Dashboard` → `04_lakeflow_waste_dashboard`; schema
> `session4_code_first` → `_code_first` objects in bronze / silver / gold, job `session4_code_first_job` →
> `lakeflow_inventory_code_first`. Re-validated live under the new names: see "2 December 2026 · shared medallion schemas" below.

Run on a real Free Edition workspace (the shared presenter workspace), through the CLI/API, following the attendee
steps where possible. Objects carried a `_TEST` suffix; nothing outside `workspace.session4_practice` and
`workspace.session4_code_first` was touched. **Result: every checked number matched; no repo changes were needed.**

| Step | Expected | Actual | |
|---|---|---|---|
| Schema + volume, upload batches 1–2 | 2 files, ~50 KB each | 50,001 / 50,353 bytes | pass |
| Notebook 01, run as a whole (after the upload) | all cells green | green in 26 s: *Your paths* printed the right values, catch-up said `already there` ×2, live-drop cell wrote batch 3 | pass |
| Files in the volume vs `data/*.csv` | byte-identical | identical (batch 3 written by the notebook) | pass |
| Pipeline dry run (validate only) | graph, no data | 7 datasets defined, completed | pass |
| `source_path` substitution in `read_files` (legacy dollar-sign syntax, since migrated to `:source_path`) | substituted | read both files | pass |
| Row counts, first run | 1160 / 1156 / 1150 / 1155 | 1160 / 1156 / 1150 / 1155; 193 store-days | pass |
| Dropped rows / warned rows | R000035, R000124, R000578, R001155 / R000354, R000577 | same | pass |
| Event log `failed_records` | `counts_add_up` 2, other five 1 | same | pass |
| Tokyo Treats SCD1 / SCD2 | R001156 wasted 7; 2 versions | same, `__START_AT`/`__END_AT` as in notebook 02 | pass |
| Void (3000007) | not in current, closed 2026-11-25 11:11 | same | pass |
| Gold, first run | top store-day Tokyo Treats 7.6 %; Pearly Pies 10.5 %, Biscotti 2.7 %; 4000099 *Unknown supplier* | same; totals 52129 / 48047 / 2930 | pass |
| Product names, store and supplier IDs in `samples.bakehouse` | present | 6 products; 48 stores 3000000–3000047; 27 suppliers 4000000–4000026 | pass |
| Batch 3 | 1451 / 1447 / 1439 / 1446; 291 rows; 0 failures; Tokyo 6.9 %; Biscotti 2.6 % | same; 241 store-days; totals 65254 / 60127 / 3672 | pass |
| Notebook 02 (one-off run) | auto-detects `workspace`; every query as titled | all green; last cell fails *before* Task 2 as documented, green after | pass |
| Homework Task 1 | 0 after normal run, 1 after full refresh, silver 1447 | no metrics after normal run; 1 (`R000671`) after full refresh; 1447 | pass |
| Homework Task 2 | 48 rows; Portland 93.5 (1620/1515); Seattle 92.0 (2811/2587); Las Vegas & SF 91.0; Unknown 94.9 (39/37) | same | pass |
| Homework Task 3 | 5 | 5 (Tokyo Treats 3 versions, four keys with 2) | pass |
| Code-first job after batches 1 + 2 | 1150 / 1155, gold = pipeline | 1160 / 1156 / 1150 / 1155 (1150 open), 1 tombstone; gold, current and history equal to the pipeline row by row | pass |
| Code-first job after batch 3 | 1439 / 1446 | 1451 / 1447 / 1439 / 1446; equal to the pipeline | pass |
| `99_reset` then re-run; then a run with no new files | same numbers | same numbers both times | pass |
| Pipeline job with a file-arrival trigger (notebook 02 Part 4), 2 December | saves; *Run now* green; trigger paused | `session4_inventory_job_TEST` (id 113014295145114) saved with trigger UNPAUSED; *Run now* green in 62 s (pipeline update 49 s, cause `JOB_TASK`): 0 new rows into bronze/silver/CDC, no expectation metrics, the 4 MVs refreshed; counts still 1451 / 1447 / 1439 / 1446; trigger then PAUSED | pass |

Durations (serverless, warm workspace; the first update came right after the dry run):
dry run 26 s · first update 42 s · batch 3 update 64 s · homework update 50 s · full refresh 36 s (server-side, create to COMPLETED).
Code-first job: 144 s first run, 73–95 s later runs (5 tasks, about 10–30 s each, 1–3 s task setup).
One-off notebook runs: notebook 01 26 s, notebook 02 52 s, homework solution 29 s.

**Still needs a manual check in the UI or a fresh account** (the API cannot show these):
- The labels *+ New → ETL pipeline*, *Start with an empty file*, *Settings → Parameters → Edit*, *Dry run*,
  *Run pipeline → Full refresh all*, the *Data quality* tab, *+ New → Add or upload data → Upload files to a volume*,
  *Jobs & Pipelines → Create → Job*, *Add trigger → File arrival*, *Job notifications*, and GitHub's *Download raw file* / *Copy raw file*.
- Whether uploading a new file starts the pipeline job by itself (the file-arrival trigger was saved and accepted, but no
  new file was uploaded, so every expected count stays valid), and how long it takes to fire.
- The catch-up cell writing batches 1 and 2 into an **empty** volume (here they were already uploaded; the same
  `write_files` function wrote batch 3, and `verify_and_simulate.py` checks that the generator matches the files).
- Whether the editor creates new pipelines in development mode (this test set `development: true` through the API).
- Serverless cold start on a fresh account.

**The pipeline job (notebook 02 Part 4) as the Jobs API saves it.** Created with only what Part 4 asks for: one pipeline task
(*Full refresh* off), a file-arrival trigger, a failure email. The API returned these settings; nothing in Part 4 or the README
contradicts them:

| Part 4 / UI step | Saved field | Value |
|---|---|---|
| Job name | `name` | `session4_inventory_job_TEST` |
| Task type **Pipeline**, *Full refresh* off | `tasks[0].pipeline_task.pipeline_id`, `.full_refresh` | the pipeline id, `false` |
| **Add trigger → File arrival**, storage location | `trigger.file_arrival.url`, `trigger.pause_status` | `/Volumes/workspace/session4_practice/raw_files/`, `UNPAUSED` → `PAUSED` |
| **Job notifications → Failure** | `email_notifications.on_failure` | the email address |
| (not in Part 4) | `max_concurrent_runs`, `queue.enabled` | `1`, `true` (defaults) |
| (not in Part 4) | `tasks[0].run_if`, `timeout_seconds` | `ALL_SUCCESS`, `0` (defaults) |

No compute settings: a pipeline task runs on the pipeline's own serverless compute.

## 2 December 2026 · `source_path` as a pipeline parameter (`:source_path`)

Why: the workspace showed *"SQL query contains a dollar sign parameter, … which is deprecated. Please migrate to the
parameter marker syntax, :param."* for the old dollar-sign `read_files` path. The file now reads `read_files(:source_path, …)`
and the value moves from **Settings → Configuration** to **Settings → Parameters** ([docs](https://docs.databricks.com/aws/en/ldp/parameters)).
Same Free Edition workspace and `_TEST` pipeline as above, all 3 batches already in the volume, triggered only.

| Step | Expected | Actual | |
|---|---|---|---|
| Old file (dollar-sign path + Configuration), dry run | completes | completed in 31 s; **no** deprecation message in the event log (0 of 357 events before, all `INFO`) | pass |
| Migrated file, `source_path` still only in **Configuration**, dry run | fails clearly | failed in 4 s: *Found the unbound parameter: source_path. To use named SQL parameters in a pipeline, provide a value for this parameter in the pipeline settings or pass one when triggering the update.* | pass |
| Configuration removed, `parameters: {source_path: …}` in pipeline settings, dry run | completes | completed in 5 s; the update records `parameters.source_path` from settings | pass |
| Full refresh all | 1451 / 1447 / 1439 / 1446 | 1451 / 1447 / 1439 / 1446 from 3 files; completed in 49 s (create to COMPLETED); 66 events, all `INFO`, none mention *dollar* or *deprecated* | pass |

Notes:
- `GET /api/2.0/pipelines/{id}` (CLI 1.19) does **not** return `spec.parameters`, even though the setting is saved and
  used. Check an update (`GET …/updates/{id}` → `parameters`) instead.
- The deprecation warning never appeared in the event log, before or after. It appears to be an editor/workspace message;
  confirm in the UI that it is gone after pasting the new file.

**Still needs a manual check in the UI:** the *Settings → Parameters → Edit* label in the Lakeflow Pipelines Editor, and
that the dollar-sign warning no longer shows for the pasted file.

## 2 December 2026 · four-task job

The job from notebook 02 Part 4: `pipeline → waste_alert → check_alerts (If/else) --true--> refresh_dashboard`
(spec: `Instructor/inventory_job.yaml`). The three new tasks were added to the existing `session4_inventory_job_TEST`
(id 113014295145114). Its pipeline task keeps its key `session4_inventory`, and `waste_alert` depends on that key (any
key works). Same Free Edition workspace and `_TEST` pipeline, all 3 batches already in the volume (no upload), so the
expected alerts are the *after batch 3* ones. Triggered only; the file-arrival trigger stayed `PAUSED`.

| Step | Expected | Actual | |
|---|---|---|---|
| Import `03_Waste_Alert.sql`; import `04_Waste_Dashboard.lvdash.json` (as `04_Waste_Dashboard_TEST`) and publish on the *Serverless Starter Warehouse* | notebook and dashboard created; every dataset query runs | the dashboard takes its name from the file name (so attendees see `04_Waste_Dashboard`); published; the 3 dataset queries ran (2 / 10 / 6 rows), and during the job's refresh the warehouse query history shows 3 queries from the dashboard, all `FINISHED`: the two-part `session4_practice.*` names resolve through the default catalog `workspace` | pass |
| Add `waste_alert` (notebook, `threshold` = `7.0`), `check_alerts` (`{{tasks.waste_alert.values.alert_count}}` `GREATER_THAN` `0`), `refresh_dashboard` (dashboard task, `outcome: true`) | saved | saved as described | pass |
| **Run now**, threshold 7.0 | 4 tasks green; `alert_count` 2; true branch; dashboard refreshed; 2 rows with one `alert_time` | run 277484042686426 green in 118 s: pipeline 52 s, `waste_alert` 43 s, `check_alerts` 1 s, `refresh_dashboard` 21 s. Notebook found catalog `workspace`, showed Chiba Chews 2026-11-26 7.7 % and Golden Crumbs 2026-11-24 7.1 %, printed `alert_count = 2`; `check_alerts` outcome `true`; `waste_alerts` 2 rows, one `alert_time` | pass |
| Threshold 8, **Run now** | `alert_count` 0; false branch; `refresh_dashboard` skipped; job green | run 550073139466649 green in 81 s; printed `alert_count = 0`, 0 rows inserted; `check_alerts` outcome `false`; `refresh_dashboard` `SKIPPED` / `EXCLUDED`: *"Excluded because its conditional dependency on check_alerts was not met."* The run succeeded, so the failure email was not triggered (inbox not checked). Threshold set back to 7.0 | pass |
| Notebook 03 without parameters (one-off `runs/submit`, widget default) | no error from the task-value cell | run 340969516988314 green in 27 s; threshold 7.0 from the widget default; `alert_count = 2`; 2 more rows. A submit run is still a job run; the docs say `taskValues.set` *does nothing* outside a job | pass |
| Normal pipeline update with `waste_alerts` in the schema | no interference | update `fc115400…` `COMPLETED`, all events `INFO`, none mention `waste_alerts`; counts still 1451 / 1447 / 1439 / 1446, 241 store-days; `waste_alerts` kept its rows. The two job runs also updated the pipeline after `waste_alerts` existed | pass |
| Notebook 01 Part A with the new `CREATE TABLE IF NOT EXISTS session4_practice.waste_alerts` (one-off submit of the widget cell + Part A cell) | green; existing table untouched | run 80291025735967 green in 18 s; `waste_alerts` still 4 rows, same 10 columns and comments | pass |

Notes:
- The resolved value of `{{tasks.waste_alert.values.alert_count}}` is not returned by the Jobs API
  (`runs/get?include_resolved_values=true` gives `null`). Evidence: the notebook's printed `alert_count` and the
  condition `outcome` flipping between `true` and `false`.
- The dashboard was published through the API with `embed_credentials: false`, so the job refreshed it as the job
  owner (the **Run as** identity). The UI publish dialog may default to embedded credentials; the dashboard task works
  with either.

**Still needs a manual check in the UI:** *Add task → If/else condition* (the **Condition** boxes and the `>` operator),
*Add task → Dashboard*, **Depends on** `check_alerts (true)`, the *Excluded* label on the run page, the dashboard rendering
in a browser, the dashboard's **Data** tab catalog drop-down (README note for catalogs other than `workspace`), and
running `03_Waste_Alert` interactively.

## 2 December 2026 · shared medallion schemas

The renamed lab (branch `lakeflow-naming-medallion` @ `3f6f002`), run with the **real** object names in the shared
Free Edition presenter workspace (profile `il-webinars`, catalog `workspace`), through the CLI/API, following the
attendee steps where the API allows. **Result: every number matched the verifier; Session 2/3's objects were not changed.**

**Cleanup first (our old test objects only):** pipeline `session4_inventory_pipeline_TEST` deleted with `--cascade`
(its 8 tables went with it), jobs `session4_inventory_job_TEST` and `session4_code_first_job_TEST` deleted, dashboard
`04_Waste_Dashboard_TEST` trashed, schemas `workspace.session4_practice` and `workspace.session4_code_first` dropped by
exact name (contents listed first: all ours), folder `session4_test/` deleted. Verified gone.

| Step | Expected | Actual | |
|---|---|---|---|
| Snapshot before | none of the new names exist | 13 objects in bronze/silver/gold, all Session 2/3 (owners avraham.gorelik / ben.hazan); no Session 4 name present | pass |
| Notebook 01, one-off run as a whole, **empty** volume | schemas no-op, volume + `gold.waste_alerts` created, catch-up writes batches 1 + 2 | green in 152 s. *Your paths*: `workspace → bronze → lakeflow_raw`, pipeline `lakeflow_inventory`, default catalog `workspace`, schema `silver`, `source_path` = trigger path = `/Volumes/workspace/bronze/lakeflow_raw/`. Catch-up: `written` ×2 (50,001 / 50,353 bytes); the live-drop cell (Part D) wrote batch 3 (25,242 bytes). All three byte-identical to `data/`. Batch 3 removed again for the trigger test | pass |
| Pipeline `lakeflow_inventory` (serverless, triggered, default `workspace.silver`, parameter `source_path`), dry run | 7 datasets in 3 schemas | 33 s; flows `workspace.bronze.inventory`, `workspace.silver.inventory`, `silver.inventory_current` (CHANGE, flow `inventory_current_cdc`), `silver.inventory_history` (CHANGE), `gold.waste_by_store_day` / `_product` / `_supplier` (MV) | pass |
| First update | 1160 / 1156 / 1150 / 1155 (1150 open), 193 store-days, totals 52129 / 48047 / 2930 | update 66 s; all the same; products, suppliers (4000099 *Unknown supplier*), top store-days 7.6 / 7.1 / 7.0, Tokyo Treats 2 versions; `event_log(TABLE(silver.inventory))` `failed_records`: `counts_add_up` 2, the other five 1 | pass |
| Dashboard import of `04_lakeflow_waste_dashboard.lvdash.json`, publish on *Serverless Starter Warehouse* | imported name from the file name | display name `04_lakeflow_waste_dashboard`; published (`embed_credentials: false`) | pass |
| Job `lakeflow_inventory_job` (4 tasks, `threshold` 7.0, file-arrival on `/Volumes/workspace/bronze/lakeflow_raw/` UNPAUSED); upload batch 3 | the trigger starts the job | run started by `FILE_ARRIVAL` **59 s** after the upload; green in 131 s: `run_pipeline` 82 s, `waste_alert` 26 s, `check_alerts` 1 s, `refresh_dashboard` 21 s | pass |
| After batch 3 | 1451 / 1447 / 1439 / 1446 (1439 open), 241 store-days, 65254 / 60127 / 3672; bronze reads 291 rows only | the same; bronze update read 291 rows; Tokyo Treats 6.9 %, 3 versions R000295 → R001156 → R001449 | pass |
| Alerts, threshold 7.0 | Chiba Chews 7.7 %, Golden Crumbs 7.1 %; true branch | `gold.waste_alerts` 2 rows, one `alert_time`; dashboard refreshed | pass |
| Trigger paused; threshold 8, **Run now** | 0 alerts, false branch | green in 74 s; 0 rows inserted; `refresh_dashboard` `SKIPPED` / `EXCLUDED` (*"Excluded because its conditional dependency on check_alerts was not met."*); threshold set back to 7.0, trigger PAUSED | pass |
| Notebook 02 before the homework | all green except the last cell | catalog detection: *Using catalog: workspace · schemas: bronze, silver, gold*; every query as titled; last cell fails with `TABLE_OR_VIEW_NOT_FOUND gold.sell_through_by_city`, as documented | pass |
| Homework on a **copy** of the pipeline source (`inventory_pipeline_homework.sql`: `known_supplier` + `gold.sell_through_by_city`), pipeline pointed at the copy | Task 1: no metrics, then 1 after full refresh | normal update 66 s: no `known_supplier` metrics; **Full refresh all** 65 s: `known_supplier` 1 (`R000671`, supplier 4000099), silver 1447, all counts unchanged | pass |
| Homework Task 2 / Task 3, homework solution notebook, notebook 02 again | 48 rows, Portland 93.5, Seattle 92.0, LV & SF 91.0, Unknown 94.9; 5 | the same; `homework_SOLUTION` green in 29 s, notebook 02 green in 52 s | pass |
| Restore the attendee source | pipeline back to `inventory_pipeline.sql` | update 66 s, counts unchanged. **`gold.sell_through_by_city` stayed** (inactive, still owned by the pipeline) after it left the source: dropped it by name, deleted the copy; next update green (49 s) | pass, see note |
| Code-first job `lakeflow_inventory_code_first` (absolute paths under `/Workspace/Users/<you>/lakeflow_code_first/`, `catalog` = `workspace`, trigger PAUSED), after all 3 batches | 1439 / 1446; equal to the pipeline | green in 121 s (setup 19, bronze 21, silver 34, cdc 26, gold 19 s): 1451 / 1447 / 1439 / 1446 (1439 open), 1 tombstone, 241 store-days, quality metrics as expected; `EXCEPT ALL` both ways = 0 for current, history (`__START_AT`/`__END_AT` vs `valid_from`/`valid_to`) and the three gold tables | pass |
| `99_reset` (`confirm` = yes) | drops only the `_code_first` objects | 22 s; removed exactly the 8 tables, the view and `bronze.checkpoints_code_first`; nothing else removed, no schema dropped | pass |
| Code-first job again | same numbers | green in 94 s; same numbers, `EXCEPT ALL` = 0 | pass |
| **Session 2/3 untouched** (snapshot after vs before) | same type, owner, rows, Delta version | all 13 pre-existing objects identical: `bronze.customers` 300 v0, `bronze.pos_transactions` 3333 v1, `bronze.transactions` 3333 v5, volume `bronze.landing`, `silver.customers` 300 v2, `silver.stores` 48 v2, `silver.transactions` 3333 v13, `gold.customer_summary` 300 v6, `gold.daily_store_sales` 806 v2, `gold.sales` 3333 v20, `gold.store_details` 48 v3, metric views `gold.customer_metrics` / `gold.sales_metrics` (also same `updated_at`). Schemas bronze/silver/gold: same owner, no comment, `updated_at` unchanged. Only our 19 objects are new | pass |

Notes from this run:
- **A dataset removed from the pipeline file is not dropped.** After the homework, taking `gold.sell_through_by_city` out of
  the source left the materialized view in place (inactive). The walkthrough's reset step now says to drop it by name.
- **Pipeline deletion and `cascade`:** the docs say a deleted Unity Catalog pipeline keeps its tables unless `cascade=true`;
  `databricks pipelines delete --help` (CLI 1.19) says deletion *cascades*. We passed `--cascade` explicitly. The default
  was not tested; the guidance (Full refresh, or drop the 7 tables by name) does not depend on it.
- **Dashboard lookup:** `GET /api/2.0/lakeview/dashboards` did not list the imported dashboard (4 others listed, retried
  for 90 s); `lakeview get <workspace object id>` returned it (`dashboard_id` `01f1ee5b…`). The bundle file
  `Instructor/inventory_job.yaml` looks the dashboard up by name; this was not tested with `bundle deploy`.
- A one-off notebook run executes every cell, so notebook 01 run as a whole also writes batch 3 (Part D). Attendees run
  the cells one by one.

Objects left in place for demo prep (all real names): pipeline `lakeflow_inventory` (`26431506-ac4d-4674-b3a7-43392b2fcb34`),
jobs `lakeflow_inventory_job` (159304634550902, trigger PAUSED, threshold 7.0) and `lakeflow_inventory_code_first`
(100692901068668, trigger PAUSED), dashboard `04_lakeflow_waste_dashboard` (published), the 7 pipeline tables,
`gold.waste_alerts` (2 rows), volume `bronze.lakeflow_raw` (3 files), the 10 `_code_first` objects, and the notebooks
under `/Workspace/Users/uriel.berdugo@databricks.com/lakeflow/` and `.../lakeflow_code_first/`.

## 6 December 2026 · `%skip`

Since this change, the catch-up cell (Part B) and the live-drop cell (Part D) of notebook 01 start with `%skip`, so
**Run all**, and a one-off job run of the notebook, skip both. The entries above that say notebook 01 run as a whole
wrote batch 3 (1 December, "Notebook 01, run as a whole"; 2 December, "Notebook 01, one-off run as a whole, **empty**
volume"; and the two notes "A one-off notebook run executes every cell") describe the notebook before `%skip`. To
re-validate the empty-volume catch-up or batch 3 from the notebook, delete the `%skip` line of that cell first (for a
one-off job run: in the imported copy). Tested on serverless with a scratch notebook: `%skip` then `%python` skips the cell
and the next cell runs; `%python` then `%skip` fails with `UsageError: Line magic function %skip not found`.

**6 December 2026 (note, no new run):** the job steps now live in the README checklist, step 9 (UI only); notebook 02 Part 4 is an optional helper with the same steps. Entries above that say "notebook 02 Part 4" describe the earlier layout.
