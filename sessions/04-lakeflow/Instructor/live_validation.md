# Session 4 · live validation, 1 December 2026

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
