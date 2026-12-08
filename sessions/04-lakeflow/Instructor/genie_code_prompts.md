# Genie Code prompts: build the pipeline in three steps

Presenter material. Three prepared prompts for **Genie Code** in the **Lakeflow Pipelines Editor** that build `pipeline/inventory_pipeline.sql` step by step: (1) the bronze → silver → gold skeleton, (2) the data quality rules, (3) AUTO CDC. After each prompt: what you should see, and the exact SQL to paste if Genie Code writes something different. The reference file stays the source of truth; the live session path (README checklist) pastes it in one go and does not need Genie Code.

## What it is and where it lives (checked in the docs on 6 December 2026)

- **Name: Genie Code.** The docs describe it as *"the AI coding and data assistant for developers and technical practitioners in the Databricks workspace"* that *"runs in notebooks, the SQL editor, the Lakeflow Pipelines Editor, AI/BI dashboards, and MLflow"* ([Genie Code](https://docs.databricks.com/aws/en/genie-code/)). The current pages use only the name *Genie Code* for the assistant and its agent; this file uses that name.
- **In the pipeline editor:** *"From Lakeflow Pipelines Editor, open the Genie Code side panel by clicking Genie Code in the upper-right corner of your workspace"* (the sparkle icon) ([Use Genie Code for pipeline development](https://docs.databricks.com/aws/en/ldp/de-agent)). It can edit the pipeline's source files, show a diff per file, and dry-run, run or full-refresh the pipeline. When it wants to run code or update the pipeline it can ask you to **Allow** / **Decline** (or *Allow in this thread* / *Always allow*), and it may stop for **Continue** / **Reject**. Stay on the editor tab while it works. (The general Genie Code page also says that by default an AI classifier approves the tool actions that carry out your request; [Approve tool actions](https://docs.databricks.com/aws/en/genie-code/navigate-genie-code#approve-tools) shows how to approve each one yourself.)
- **Requirements: the pages differ; confirm in the rehearsal.** [Use Genie Code for pipeline development](https://docs.databricks.com/aws/en/ldp/de-agent) lists partner-powered AI features (account and workspace) and a supported region as requirements for its data engineering use. The [Genie Code](https://docs.databricks.com/aws/en/genie-code/) page lists the same for its agentic capabilities and adds that without partner-powered AI features Genie Code is still available, but without its agentic capabilities. Which applies to your rehearsal account shows only in the editor: does the agent edit the file?
- **Free Edition: not verified.** The [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) page does not list Genie Code among the unsupported features, but no page I found states positively that Genie Code works in Free Edition. Confirm it in the rehearsal account (sparkle icon visible in the pipeline editor, an agent reply that edits the file). The Genie Code page also notes pay-as-you-go billing from 8 July 2026 with a per-user free monthly allowance; check what that means for Free Edition before you rely on it live.

## Before the first prompt

Do README checklist steps 1-4 and 6 (schemas, volume `bronze.lakeflow_raw` with `inventory_batch_1.csv` and `inventory_batch_2.csv`, the pipeline `lakeflow_inventory` with default catalog `workspace`, default schema `silver`, an empty SQL file, and the parameter `source_path` = `/Volumes/workspace/bronze/lakeflow_raw/`). Skip step 5 (pasting the file): Genie Code writes it. Open the Genie Code panel in the editor of that pipeline. Expected numbers below are for batches 1 + 2 in the volume, from `scripts/verify_and_simulate.py`, which checks this file.

## Prompt 1 · The skeleton: bronze → silver → gold

```text
In this pipeline's SQL file, build a simple bronze -> silver -> gold pipeline in Lakeflow Spark Declarative Pipelines SQL.
Use the pipeline's default catalog: no USE CATALOG or USE SCHEMA, and name every table with its schema only (bronze., silver., gold.).
Use CREATE OR REFRESH, give every table a COMMENT that starts with 'Added in Session 4.', and create no other tables.

1. bronze.inventory: a streaming table that reads every CSV file in the folder of the pipeline parameter source_path,
   written as the parameter marker :source_path, exactly:
   FROM STREAM read_files(:source_path, format => 'csv', header => true, inferColumnTypes => true).
   Keep all columns (SELECT *) and add _metadata.file_name AS source_file and current_timestamp() AS ingested_at.
2. silver.inventory: a streaming table FROM STREAM(bronze.inventory) that casts the columns:
   report_id STRING, franchiseID BIGINT, report_date DATE, product = NULLIF(TRIM(product), ''),
   baked_units, sold_units, wasted_units INT, supplierID BIGINT, submitted_at TIMESTAMP,
   operation = UPPER(TRIM(operation)), and keeps source_file and ingested_at. No data quality rules yet.
3. Three materialized views that read silver.inventory (a batch read, no STREAM), each with GROUP BY ALL and
   ROUND(100 * SUM(wasted_units) / SUM(baked_units), 1) AS waste_rate_pct:
   - gold.waste_by_store_day: report_date, franchiseID; LEFT JOIN samples.bakehouse.sales_franchises on franchiseID for
     COALESCE(name, 'Unknown store') AS store_name, city, country, size; SUM of baked_units, sold_units, wasted_units;
     waste_rate_pct; COUNT(DISTINCT product) AS products_reported.
   - gold.waste_by_product: product; SUM of baked_units, sold_units, wasted_units; waste_rate_pct.
   - gold.waste_by_supplier: supplierID; LEFT JOIN samples.bakehouse.sales_suppliers on supplierID for
     COALESCE(name, 'Unknown supplier') AS supplier_name and ingredient; SUM of baked_units and wasted_units; waste_rate_pct.
Then do a dry run, and if it is clean, run the pipeline.
```

**What you should see**
- Graph: **5** nodes. `bronze.inventory` → `silver.inventory` → `gold.waste_by_store_day`, `gold.waste_by_product`, `gold.waste_by_supplier`.
- Rows: **1160** in `bronze.inventory` and **1160** in `silver.inventory` (no rules yet, so nothing is dropped). `gold.waste_by_store_day` has **194** rows (one of them a store-day in **2062**, the typo), `gold.waste_by_product` **7** (one with an empty product).
- No **Data quality** numbers yet.

**If Genie Code produces something different, paste this** (replace the whole file; the comments are already the final ones):

```sql
CREATE OR REFRESH STREAMING TABLE bronze.inventory
COMMENT 'Added in Session 4. Raw franchise inventory reports, one row per CSV line, column types inferred, no quality filtering.'
AS SELECT *,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingested_at
FROM STREAM read_files(:source_path, format => 'csv', header => true, inferColumnTypes => true);

CREATE OR REFRESH STREAMING TABLE silver.inventory
COMMENT 'Added in Session 4. Typed inventory reports. Rows that break a DROP ROW rule are left out.'
AS SELECT
  CAST(report_id AS STRING)          AS report_id,
  CAST(franchiseID AS BIGINT)        AS franchiseID,
  CAST(report_date AS DATE)          AS report_date,
  NULLIF(TRIM(product), '')          AS product,
  CAST(baked_units AS INT)           AS baked_units,
  CAST(sold_units AS INT)            AS sold_units,
  CAST(wasted_units AS INT)          AS wasted_units,
  CAST(supplierID AS BIGINT)         AS supplierID,
  CAST(submitted_at AS TIMESTAMP)    AS submitted_at,
  UPPER(TRIM(operation))             AS operation,
  source_file,
  ingested_at
FROM STREAM(bronze.inventory);

CREATE OR REFRESH MATERIALIZED VIEW gold.waste_by_store_day
COMMENT 'Added in Session 4. Units baked, sold and wasted per store and day, with the waste rate in percent and how many of the 6 products were reported.'
AS SELECT c.report_date, c.franchiseID,
  COALESCE(f.name, 'Unknown store') AS store_name, f.city, f.country, f.size,
  SUM(c.baked_units) AS baked_units, SUM(c.sold_units) AS sold_units, SUM(c.wasted_units) AS wasted_units,
  ROUND(100 * SUM(c.wasted_units) / SUM(c.baked_units), 1) AS waste_rate_pct,
  COUNT(DISTINCT c.product) AS products_reported
FROM silver.inventory c
LEFT JOIN samples.bakehouse.sales_franchises f ON c.franchiseID = f.franchiseID
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW gold.waste_by_product
COMMENT 'Added in Session 4. Units baked, sold and wasted per product, with the waste rate in percent.'
AS SELECT product,
  SUM(baked_units) AS baked_units, SUM(sold_units) AS sold_units, SUM(wasted_units) AS wasted_units,
  ROUND(100 * SUM(wasted_units) / SUM(baked_units), 1) AS waste_rate_pct
FROM silver.inventory
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW gold.waste_by_supplier
COMMENT 'Added in Session 4. Units wasted per ingredient supplier. Unknown supplier IDs stay visible.'
AS SELECT c.supplierID,
  COALESCE(s.name, 'Unknown supplier') AS supplier_name, s.ingredient,
  SUM(c.baked_units) AS baked_units, SUM(c.wasted_units) AS wasted_units,
  ROUND(100 * SUM(c.wasted_units) / SUM(c.baked_units), 1) AS waste_rate_pct
FROM silver.inventory c
LEFT JOIN samples.bakehouse.sales_suppliers s ON c.supplierID = s.supplierID
GROUP BY ALL;
```

## Prompt 2 · Data quality: six row rules in silver, two business rules in gold

```text
Add data quality expectations to this pipeline. Change nothing else.
Write each rule as CONSTRAINT <name> EXPECT (<condition>) in a list in parentheses right after the table name,
with ON VIOLATION DROP ROW only where I say drop. Do not use FAIL UPDATE.

On silver.inventory, six row rules:
- has_product: product IS NOT NULL - drop
- non_negative_counts: baked_units >= 0 AND sold_units >= 0 AND wasted_units >= 0 - drop
- waste_within_baked: wasted_units <= baked_units - drop
- not_in_future: report_date <= current_date() - drop
- known_store: franchiseID BETWEEN 3000000 AND 3000047 - warn only (no ON VIOLATION)
- counts_add_up: sold_units + wasted_units <= baked_units - warn only

On gold.waste_by_store_day, two business rules on the aggregate, both warn only:
- complete_store_day: products_reported = 6
- plausible_waste_rate: waste_rate_pct BETWEEN 0 AND 15

Then run the pipeline with a full refresh of all tables, so the new silver rules also check the rows already read.
```

**What you should see** (after the full refresh)
- Graph: still **5** nodes. `silver.inventory` now has **1156** rows (4 dropped). `gold.waste_by_store_day` **193**, `gold.waste_by_product` **6**.
- `silver.inventory` → **Data quality** tab: `counts_add_up` **2** failed, `has_product`, `non_negative_counts`, `waste_within_baked`, `not_in_future`, `known_store` **1** each.
- `gold.waste_by_store_day` → **Data quality** tab: `complete_store_day` **3** failed (Floured Fantasies and Sapporo Sweets on 23 Nov, rows silver dropped; the unknown store), `plausible_waste_rate` **0**.
- If it ran a normal update instead of a full refresh: silver still has **1160** rows (a new rule checks only new rows), and gold shows `complete_store_day` **2** (the 2062 store-day, the unknown store) and `plausible_waste_rate` **1** (Floured Fantasies 23 Nov at **18.7 %**, inflated by the bad row). A good moment: the gold rule caught what silver let through. Then click **Run pipeline → Full refresh all**.

**If Genie Code produces something different, paste these** two statements in place of `silver.inventory` and `gold.waste_by_store_day`:

```sql
CREATE OR REFRESH STREAMING TABLE silver.inventory (
  CONSTRAINT has_product         EXPECT (product IS NOT NULL)                                       ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_counts EXPECT (baked_units >= 0 AND sold_units >= 0 AND wasted_units >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT waste_within_baked  EXPECT (wasted_units <= baked_units)                               ON VIOLATION DROP ROW,
  CONSTRAINT not_in_future       EXPECT (report_date <= current_date())                             ON VIOLATION DROP ROW,
  CONSTRAINT known_store         EXPECT (franchiseID BETWEEN 3000000 AND 3000047),
  CONSTRAINT counts_add_up       EXPECT (sold_units + wasted_units <= baked_units)
)
COMMENT 'Added in Session 4. Typed inventory reports. Rows that break a DROP ROW rule are left out.'
AS SELECT
  CAST(report_id AS STRING)          AS report_id,
  CAST(franchiseID AS BIGINT)        AS franchiseID,
  CAST(report_date AS DATE)          AS report_date,
  NULLIF(TRIM(product), '')          AS product,
  CAST(baked_units AS INT)           AS baked_units,
  CAST(sold_units AS INT)            AS sold_units,
  CAST(wasted_units AS INT)          AS wasted_units,
  CAST(supplierID AS BIGINT)         AS supplierID,
  CAST(submitted_at AS TIMESTAMP)    AS submitted_at,
  UPPER(TRIM(operation))             AS operation,
  source_file,
  ingested_at
FROM STREAM(bronze.inventory);

CREATE OR REFRESH MATERIALIZED VIEW gold.waste_by_store_day (
  CONSTRAINT complete_store_day   EXPECT (products_reported = 6),
  CONSTRAINT plausible_waste_rate EXPECT (waste_rate_pct BETWEEN 0 AND 15)
)
COMMENT 'Added in Session 4. Units baked, sold and wasted per store and day, with the waste rate in percent and how many of the 6 products were reported.'
AS SELECT c.report_date, c.franchiseID,
  COALESCE(f.name, 'Unknown store') AS store_name, f.city, f.country, f.size,
  SUM(c.baked_units) AS baked_units, SUM(c.sold_units) AS sold_units, SUM(c.wasted_units) AS wasted_units,
  ROUND(100 * SUM(c.wasted_units) / SUM(c.baked_units), 1) AS waste_rate_pct,
  COUNT(DISTINCT c.product) AS products_reported
FROM silver.inventory c
LEFT JOIN samples.bakehouse.sales_franchises f ON c.franchiseID = f.franchiseID
GROUP BY ALL;
```

## Prompt 3 · Corrections and voids: AUTO CDC, SCD Type 1 and Type 2

```text
Stores re-send corrected reports and sometimes void one (operation = 'DELETE'). Add change data capture with AUTO CDC
(not APPLY CHANGES, not MERGE), reading FROM STREAM(silver.inventory), placed between silver.inventory and the gold views:
- silver.inventory_current: CREATE OR REFRESH STREAMING TABLE with only a COMMENT (no query), filled by a flow
  CREATE FLOW inventory_current_cdc AS AUTO CDC INTO silver.inventory_current FROM STREAM(silver.inventory)
  KEYS (franchiseID, report_date, product), APPLY AS DELETE WHEN operation = 'DELETE', SEQUENCE BY submitted_at
  (it is already a TIMESTAMP in silver), COLUMNS * EXCEPT (operation, source_file, ingested_at), STORED AS SCD TYPE 1.
- silver.inventory_history: the same, with the flow inventory_history_cdc and STORED AS SCD TYPE 2.
Then make the three gold materialized views read silver.inventory_current instead of silver.inventory. Change nothing else.
Run the pipeline (a normal update).
```

**What you should see**
- Graph: **7** nodes. `silver.inventory` → `silver.inventory_current` and `silver.inventory_history`; the three gold views now hang off `silver.inventory_current`.
- Rows: `silver.inventory_current` **1150**, `silver.inventory_history` **1155** (both new tables read all of silver). `gold.waste_by_store_day` **193**.
- `gold.waste_by_store_day` → **Data quality**: `complete_store_day` **4** (Kyoto Kravings 23 Nov is now incomplete too: its voided Outback Oatmeal report is gone from current), `plausible_waste_rate` **0**. The file now equals `pipeline/inventory_pipeline.sql` apart from comments; from here the session continues at README checklist step 8 with the same numbers.

**If Genie Code produces something different, paste this:** select all in the file and paste the whole reference file `pipeline/inventory_pipeline.sql` (**Copy raw file**). The CDC part of it, for reading along:

```sql
CREATE OR REFRESH STREAMING TABLE silver.inventory_current
COMMENT 'Added in Session 4. Current inventory report per store, day and product (SCD Type 1). Corrections replace, voids remove.';

CREATE FLOW inventory_current_cdc AS AUTO CDC INTO silver.inventory_current
FROM STREAM(silver.inventory)
KEYS (franchiseID, report_date, product)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY submitted_at
COLUMNS * EXCEPT (operation, source_file, ingested_at)
STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE silver.inventory_history
COMMENT 'Added in Session 4. Every version of every inventory report (SCD Type 2): the audit trail of corrections and voids.';

CREATE FLOW inventory_history_cdc AS AUTO CDC INTO silver.inventory_history
FROM STREAM(silver.inventory)
KEYS (franchiseID, report_date, product)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY submitted_at
COLUMNS * EXCEPT (operation, source_file, ingested_at)
STORED AS SCD TYPE 2;
```
