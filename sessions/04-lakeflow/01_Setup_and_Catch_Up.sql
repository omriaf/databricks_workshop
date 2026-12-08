-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 4 · Setup, catch-up and build the pipeline (OPTIONAL helper)
-- MAGIC
-- MAGIC **From Raw to Trusted · 15 December 2026**
-- MAGIC
-- MAGIC > **Optional helper. The session does not need this notebook.** The live path is the UI checklist in the Session 4 README (create the volume, upload the files, build the pipeline, all in the UI, with the fixed values from its *Values you will need* table). Use this notebook only if you want help: a `catalog` box for a catalog not named `workspace`, a **Your paths** cell that prints every value, the **catch-up** cell if you could not download the files, and the **live-drop** cell.
-- MAGIC
-- MAGIC Bakehouse stores send a report every evening: for each product, how many units they **baked**, **sold** and **wasted**.
-- MAGIC Sometimes a store finds a mistake and sends a **corrected** report for an earlier day. Sometimes it **voids** a report.
-- MAGIC Today we turn these raw CSV files into trusted tables with one declarative pipeline.
-- MAGIC
-- MAGIC | Part | What you do | Time |
-- MAGIC | --- | --- | --- |
-- MAGIC | A | Make sure the schemas `bronze`, `silver` and `gold` exist; create the volume `bronze.lakeflow_raw` and the empty alert table `gold.waste_alerts` | 1 min |
-- MAGIC | B | Upload `inventory_batch_1.csv` and `inventory_batch_2.csv` to the volume (or use the catch-up cell) | 2 min |
-- MAGIC | C | Build and run the pipeline from `inventory_pipeline.sql` | 10 min |
-- MAGIC | D | The live drop: add `inventory_batch_3.csv`; the job (README checklist step 9) runs the pipeline again | 3 min |
-- MAGIC
-- MAGIC **Compute:** select **Serverless** at the top right of this notebook. Some cells use Python, so a SQL warehouse is not enough here.
-- MAGIC
-- MAGIC **Your catalog:** everything uses the catalog `workspace`. If your catalog has another name (see **Catalog** in the left sidebar), change it in **one place only**: the `catalog` box at the top of this notebook, after you run the first cell. The **Your paths** cell in Part A then prints every value you paste later, already set for your catalog. Notebook 02 finds your catalog by itself.
-- MAGIC
-- MAGIC **Safe to re-run.** Nothing here deletes or replaces your work from Sessions 1–3. Today's tables go into the same `bronze`, `silver` and `gold` schemas as Session 2's tables, under new names (`bronze.inventory`, `silver.inventory_current`, `gold.waste_by_store_day`, ...). The lab never changes Session 2's tables. Skipped Session 2? No problem: Part A creates the three schemas if they are missing.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Creates the "catalog" box at the top of the notebook. Change it there only if your catalog is not "workspace".
-- MAGIC dbutils.widgets.text("catalog", "workspace", "Catalog")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part A · The schemas and the volume
-- MAGIC A **schema** groups tables, like a folder. A **volume** is a place in Unity Catalog for files, such as CSVs.
-- MAGIC We use the medallion schemas from Session 2: `bronze` (raw), `silver` (cleaned) and `gold` (ready for reports). `IF NOT EXISTS` leaves them, and every table in them, as they are.
-- MAGIC The cell also creates the empty table `gold.waste_alerts`. The job's alert task (notebook 03) fills it later; the pipeline never touches it.

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- Created in Session 2. IF NOT EXISTS: if they are there, nothing changes (no comment, no owner, no table touched).
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE VOLUME IF NOT EXISTS bronze.lakeflow_raw
COMMENT 'Added in Session 4. Landing place for the franchise inventory CSV files. The pipeline reads every file in it.';

-- Empty until the job's alert task (03_Waste_Alert) runs. Same definition as in notebook 03.
CREATE TABLE IF NOT EXISTS gold.waste_alerts (
  alert_time     TIMESTAMP COMMENT 'When the alert task ran.',
  threshold_pct  DOUBLE    COMMENT 'The threshold used in that run, in percent.',
  report_date    DATE,
  franchiseID    BIGINT,
  store_name     STRING,
  city           STRING,
  country        STRING,
  baked_units    BIGINT,
  wasted_units   BIGINT,
  waste_rate_pct DOUBLE
)
COMMENT 'Added in Session 4. Store-days whose waste rate was above the alert threshold, one set of rows per alert run. Written by 03_Waste_Alert, not by the pipeline.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Your paths
-- MAGIC The next cell prints every value you need today, for **your** catalog. Keep its output open: you copy from it in Parts B and C, and for the job (README checklist step 9; the same values as the README table *Values you will need*, for your catalog).

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # YOUR PATHS · built from the "catalog" box. Copy from this output; never type a path by hand.
-- MAGIC catalog = dbutils.widgets.get("catalog")
-- MAGIC volume_path = f"/Volumes/{catalog}/bronze/lakeflow_raw/"
-- MAGIC print(f"Upload the CSV files to the volume:         {catalog} → bronze → lakeflow_raw")
-- MAGIC print(f"Pipeline name:                              lakeflow_inventory")
-- MAGIC print(f"Pipeline default catalog:                   {catalog}")
-- MAGIC print(f"Pipeline default schema:                    silver")
-- MAGIC print(f"Pipeline parameter key:                     source_path")
-- MAGIC print(f"Pipeline parameter value:                   {volume_path}")
-- MAGIC print(f"Job file-arrival trigger, storage location: {volume_path}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part B · Bring in the raw files: upload to a volume, then Auto Loader ingests them
-- MAGIC
-- MAGIC **Lakeflow Connect** is the "ingest" part of Lakeflow. In the words of the [Databricks docs](https://docs.databricks.com/aws/en/ingestion/overview): *"Lakeflow Connect offers connectors to ingest data from local files, popular enterprise applications, databases, cloud storage, message buses, and more."*
-- MAGIC Today we use the simplest path: **upload files to a Unity Catalog volume**. The pipeline's bronze table then ingests them with **Auto Loader** (`read_files`), file by file. For real source systems you would use a Lakeflow Connect **managed connector** (for example Salesforce or SQL Server).
-- MAGIC
-- MAGIC 1. Click **+ New → Add or upload data → Upload files to a volume**.
-- MAGIC 2. Choose the volume shown in **Your paths** (usually **workspace → bronze → lakeflow_raw**).
-- MAGIC 3. Drag in **`inventory_batch_1.csv`** and **`inventory_batch_2.csv`**. Click **Upload**.
-- MAGIC 4. Keep **`inventory_batch_3.csv`** for later. It is the "live drop" in Part D.
-- MAGIC
-- MAGIC Put only these CSV files in this volume. The pipeline reads **every** file in it.
-- MAGIC
-- MAGIC ### Catch-up: no files? Use the next cell
-- MAGIC Missed the upload, or could not download the files? Use the next cell once. It writes the same two files into your volume (the same bytes as the files on GitHub).
-- MAGIC
-- MAGIC 1. In the next cell, **delete the first line, `%skip`**. The cell now starts with `%python`.
-- MAGIC 2. Click **Run** on that cell (the ▶ at its top right, or Shift+Enter).
-- MAGIC
-- MAGIC You do not need to read the code. It never overwrites a file that is already there.
-- MAGIC
-- MAGIC **Why the `%skip`?** It makes **Run all** pass over this cell, so it never writes files behind your back. **Already uploaded the files?** Leave the cell as it is. If the browser renamed your upload (for example `inventory_batch_1 (1).csv`), this cell would add a second copy and the pipeline would read every report twice.

-- COMMAND ----------

-- MAGIC %skip
-- MAGIC %python
-- MAGIC # CATCH-UP · writes inventory_batch_1.csv and inventory_batch_2.csv into your volume. One click, safe to re-run.
-- MAGIC import os
-- MAGIC VOLUME = f"/Volumes/{dbutils.widgets.get('catalog')}/bronze/lakeflow_raw"
-- MAGIC
-- MAGIC # --- BEGIN SHARED GENERATOR ---
-- MAGIC import csv, hashlib, io
-- MAGIC
-- MAGIC STORES = range(3000000, 3000048)          # samples.bakehouse.sales_franchises
-- MAGIC PRODUCTS = {                              # product: (supplierID, base units baked, waste %)
-- MAGIC     "Golden Gate Ginger":     (4000013, 40, 6),   # Ginger Gems
-- MAGIC     "Outback Oatmeal":        (4000011, 50, 5),   # Oat Oasis
-- MAGIC     "Austin Almond Biscotti": (4000002, 30, 4),   # Almond Delights
-- MAGIC     "Tokyo Tidbits":          (4000016, 45, 7),   # Sesame Seeds
-- MAGIC     "Pearly Pies":            (4000005, 25, 12),  # Pecan Pleasures
-- MAGIC     "Orchard Oasis":          (4000015, 35, 8),   # Honey Hives
-- MAGIC }
-- MAGIC DAYS = {1: ["2026-11-23", "2026-11-24"], 2: ["2026-11-25", "2026-11-26"], 3: ["2026-11-27"]}
-- MAGIC COLUMNS = ["report_id", "franchiseID", "report_date", "product", "baked_units", "sold_units",
-- MAGIC            "wasted_units", "supplierID", "submitted_at", "operation"]
-- MAGIC
-- MAGIC def h(*parts):
-- MAGIC     return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:8], 16)
-- MAGIC
-- MAGIC def report(store, day, product):
-- MAGIC     supplier, base, waste_pct = PRODUCTS[product]
-- MAGIC     baked = base * (80 + h("size", store) % 60) // 100 + h("b", store, day, product) % 9
-- MAGIC     wasted = baked * (waste_pct + h("w", store, day, product) % 5 - 2) // 100
-- MAGIC     sold = baked - wasted - h("l", store, day, product) % 3
-- MAGIC     secs = h("t", store, day, product) % 10800
-- MAGIC     stamp = f"{day} {20 + secs // 3600:02d}:{secs // 60 % 60:02d}:{secs % 60:02d}"
-- MAGIC     return dict(franchiseID=store, report_date=day, product=product, baked_units=baked,
-- MAGIC                 sold_units=sold, wasted_units=wasted, supplierID=supplier,
-- MAGIC                 submitted_at=stamp, operation="UPSERT")
-- MAGIC
-- MAGIC def fix(row, **changes):
-- MAGIC     return {**row, **changes}
-- MAGIC
-- MAGIC def build_batches():
-- MAGIC     batches = {b: [report(s, d, p) for d in days for s in STORES for p in PRODUCTS]
-- MAGIC                for b, days in DAYS.items()}
-- MAGIC     def find(b, store, day, product):
-- MAGIC         return next(r for r in batches[b] if (r["franchiseID"], r["report_date"], r["product"]) == (store, day, product))
-- MAGIC     # Dirty rows (deliberate, see README "Dataset")
-- MAGIC     d1 = find(1, 3000005, "2026-11-23", "Pearly Pies");    d1.update(wasted_units=d1["baked_units"] + 15, sold_units=0)
-- MAGIC     d2 = find(1, 3000010, "2026-11-24", "Orchard Oasis");  d2.update(sold_units=d2["baked_units"] - d2["wasted_units"] + 3)
-- MAGIC     d3 = find(1, 3000020, "2026-11-23", "Tokyo Tidbits");  good_d3 = dict(d3); d3.update(sold_units=-d3["sold_units"])
-- MAGIC     batches[1].append(report(3000048, "2026-11-23", "Golden Gate Ginger"))                  # unknown store
-- MAGIC     batches[1].append(fix(report(3000030, "2026-11-24", "Outback Oatmeal"), product=""))     # blank product
-- MAGIC     batches[2].append(fix(report(3000040, "2026-11-25", "Outback Oatmeal"), report_date="2062-11-25"))  # future date
-- MAGIC     find(2, 3000015, "2026-11-25", "Austin Almond Biscotti").update(supplierID=4000099)     # unknown supplier
-- MAGIC     # Corrections and a void (CDC), all for earlier store-day-products
-- MAGIC     story = find(1, 3000001, "2026-11-24", "Golden Gate Ginger")                            # Tokyo Treats
-- MAGIC     c2 = find(1, 3000012, "2026-11-23", "Outback Oatmeal")
-- MAGIC     c3 = find(1, 3000025, "2026-11-24", "Pearly Pies")
-- MAGIC     c4 = find(1, 3000044, "2026-11-23", "Tokyo Tidbits")
-- MAGIC     c7 = find(2, 3000033, "2026-11-26", "Austin Almond Biscotti")
-- MAGIC     batches[2] += [
-- MAGIC         fix(story, wasted_units=story["wasted_units"] + 5, sold_units=story["sold_units"] - 5, submitted_at="2026-11-25 09:15:00"),
-- MAGIC         fix(c2, wasted_units=c2["wasted_units"] + 3, sold_units=c2["sold_units"] - 3, submitted_at="2026-11-25 08:40:00"),
-- MAGIC         fix(c3, baked_units=c3["baked_units"] + 6, sold_units=c3["sold_units"] + 6, submitted_at="2026-11-25 12:02:00"),
-- MAGIC         fix(c4, wasted_units=c4["wasted_units"] - 2, sold_units=c4["sold_units"] + 2, submitted_at="2026-11-26 10:30:00"),
-- MAGIC         fix(find(1, 3000007, "2026-11-23", "Outback Oatmeal"), operation="DELETE", submitted_at="2026-11-25 11:11:00"),
-- MAGIC     ]
-- MAGIC     batches[3] += [
-- MAGIC         fix(story, wasted_units=story["wasted_units"] + 3, sold_units=story["sold_units"] - 3, submitted_at="2026-11-27 10:05:00"),
-- MAGIC         fix(good_d3, submitted_at="2026-11-27 09:00:00"),
-- MAGIC         fix(c7, wasted_units=c7["wasted_units"] + 4, sold_units=c7["sold_units"] - 4, submitted_at="2026-11-27 11:45:00"),
-- MAGIC     ]
-- MAGIC     files, n = {}, 0
-- MAGIC     for b, rows in batches.items():
-- MAGIC         out = io.StringIO()
-- MAGIC         writer = csv.DictWriter(out, fieldnames=COLUMNS, lineterminator="\n")
-- MAGIC         writer.writeheader()
-- MAGIC         for row in rows:
-- MAGIC             n += 1
-- MAGIC             writer.writerow(dict(row, report_id=f"R{n:06d}"))
-- MAGIC         files[f"inventory_batch_{b}.csv"] = out.getvalue()
-- MAGIC     return files
-- MAGIC # --- END SHARED GENERATOR ---
-- MAGIC
-- MAGIC def write_files(names):
-- MAGIC     for name, text in build_batches().items():
-- MAGIC         path = f"{VOLUME}/{name}"
-- MAGIC         if name not in names:
-- MAGIC             continue
-- MAGIC         if os.path.exists(path):
-- MAGIC             print("already there:", path)
-- MAGIC             continue
-- MAGIC         with open(path, "w", encoding="utf-8", newline="") as f:
-- MAGIC             f.write(text)
-- MAGIC         print("written:      ", path)
-- MAGIC
-- MAGIC write_files(["inventory_batch_1.csv", "inventory_batch_2.csv"])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Check: what is in the volume?
-- MAGIC You should see `inventory_batch_1.csv` (about 50 KB) and `inventory_batch_2.csv` (about 50 KB).

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(dbutils.fs.ls(f"/Volumes/{dbutils.widgets.get('catalog')}/bronze/lakeflow_raw/"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part C · Build the pipeline (build exactly ONE)
-- MAGIC
-- MAGIC **Lakeflow Spark Declarative Pipelines** (formerly DLT): you declare *what* each table is; Lakeflow works out the order, runs it, and checks the data.
-- MAGIC
-- MAGIC 1. Click **+ New → ETL pipeline** (or **Jobs & Pipelines → Create → ETL pipeline**). The **Lakeflow Pipelines Editor** opens.
-- MAGIC 2. Name it `lakeflow_inventory`. Set the default **catalog** and **schema** to the values in **Your paths** (usually `workspace` and `silver`). The pipeline file names a schema for every table (`bronze.inventory`, `silver.inventory_current`, `gold.waste_by_store_day`, ...), so one pipeline writes into all three schemas.
-- MAGIC 3. Start with an **empty file** and choose **SQL**.
-- MAGIC 4. Go to the GitHub tab you opened from the Session 4 guide (README, *Before the workshop*, step 4): `pipeline/inventory_pipeline.sql`. Click **Copy raw file** and paste it into the empty file. Do not change anything in it.
-- MAGIC 5. Open the pipeline **Settings**. In the **Parameters** section click **Edit** and add one parameter, then click **Save**:
-- MAGIC    - Key: `source_path`
-- MAGIC    - Value: copy *Pipeline parameter value* from **Your paths** (usually `/Volumes/workspace/bronze/lakeflow_raw/`)
-- MAGIC
-- MAGIC    The pipeline file reads it as `:source_path`, a [pipeline parameter](https://docs.databricks.com/aws/en/ldp/parameters). Use **Parameters**, not **Configuration**.
-- MAGIC 6. Click **Dry run**. It checks the code and draws the graph without writing data. Fix any red message before you go on.
-- MAGIC 7. Click **Run pipeline**. The first start of serverless compute can take a few minutes. That is normal.
-- MAGIC
-- MAGIC **Free Edition:** you can have only one active pipeline of each type, so build only this one. Keep it in **Triggered** mode (runs when you click Run, or when a job starts it). Never switch it to Continuous.
-- MAGIC
-- MAGIC ### The words you will see in the graph
-- MAGIC | Term | In one line |
-- MAGIC | --- | --- |
-- MAGIC | **Streaming table** | A table that processes each source row once. Each run reads only the data it has not seen yet (tracked in its checkpoint); a full refresh replays everything. `bronze.inventory`, `silver.inventory` |
-- MAGIC | **Expectation** | A data quality rule on a table. It can warn (keep and count), drop the row (leave it out and count), or fail the update. |
-- MAGIC | **CDC** (change data capture) | Applying changes, such as a corrected or voided report, to a table that keeps one row per key. |
-- MAGIC | **SCD Type 1** | Keep only the latest version of each row. `silver.inventory_current` |
-- MAGIC | **SCD Type 2** | Keep every version, with `__START_AT` and `__END_AT` showing when each was valid. `silver.inventory_history` |
-- MAGIC | **Materialized view** | A stored query result over all current data, up to date as of its last refresh. `gold.waste_by_store_day`, `gold.waste_by_product`, `gold.waste_by_supplier` |
-- MAGIC
-- MAGIC When the run is green, open **02_Explore_Schedule_and_Homework** to look at the results.
-- MAGIC
-- MAGIC **If the run fails:**
-- MAGIC - *Found the unbound parameter: source_path*: the parameter in step 5 is missing, or was added under **Configuration** instead of **Parameters**.
-- MAGIC - *Path does not exist*: the `source_path` value in step 5 has a typo. Copy it again from **Your paths**.
-- MAGIC - *Schema or catalog not found*: run Part A of this notebook first, and compare step 2 with **Your paths**.
-- MAGIC - *No files found*: upload the files, or use the catch-up cell in Part B (delete its first line `%skip`, then click **Run**).
-- MAGIC - *Table already exists* or *already managed by another pipeline*: a table with one of the 7 pipeline names (`bronze.inventory`, `silver.inventory`, `silver.inventory_current`, `silver.inventory_history`, `gold.waste_by_*`) is already there, for example from an earlier pipeline. Ask the presenter. Never drop a schema to fix it: `bronze`, `silver` and `gold` also hold Session 2's tables.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part D · The live drop: a new file arrives
-- MAGIC
-- MAGIC `inventory_batch_3.csv` has one new day of reports, plus three corrections for earlier days.
-- MAGIC
-- MAGIC 1. Upload `inventory_batch_3.csv` to the same volume (**+ New → Add or upload data → Upload files to a volume**), **or** use the next cell: **delete its first line, `%skip`**, then click **Run** on that cell. Do this only after your pipeline (Part C) has run once: the point is to watch the new file arrive.
-- MAGIC 2. **The job runs it.** If you built the job (README checklist step 9, or notebook 02, Part 4) with the **file-arrival** trigger, wait: it starts by itself within a few minutes. No trigger, or the trigger is paused? Open the job and click **Run now**. The job runs the pipeline, then the alert, the If/else and the dashboard refresh.
-- MAGIC    - Only if you did **not** build the job: go back to the pipeline and click **Run pipeline** instead.
-- MAGIC    - Do not do both. A pipeline runs one update at a time, so a **Run pipeline** click while the job is running does not give you a second, parallel update: it can make the job's pipeline task or your click fail. And an update you start by hand does not run the job's alert tasks.
-- MAGIC 3. Look at the pipeline graph (in the job run, click the pipeline task, or open the pipeline): `bronze.inventory` reads **only the new file** (291 rows), not all three. That is what a streaming table does.
-- MAGIC
-- MAGIC The next cell starts with `%skip`, so **Run all** never drops batch 3 before your pipeline exists.
-- MAGIC
-- MAGIC If the next cell says *run the catch-up cell first*: you used the catch-up cell in Part B earlier, but the notebook has restarted since. In the catch-up cell, delete the first line `%skip` (if it is still there) and click **Run** on that cell (it skips files that are already there). Then run the next cell again. Uploaded batches 1 and 2 yourself? Then upload batch 3 the same way; do not use the catch-up cell.

-- COMMAND ----------

-- MAGIC %skip
-- MAGIC %python
-- MAGIC # LIVE DROP · writes inventory_batch_3.csv into your volume (uses the code from the catch-up cell).
-- MAGIC try:
-- MAGIC     write_files(["inventory_batch_3.csv"])
-- MAGIC except NameError:
-- MAGIC     print("In the catch-up cell (Part B), delete the first line %skip and click Run. Then run this cell again. "
-- MAGIC           "Uploaded batches 1 and 2 yourself? Upload inventory_batch_3.csv the same way instead.")
