-- Session 4 · Bakehouse inventory & waste pipeline (Lakeflow Spark Declarative Pipelines)
-- Paste this whole file into ONE pipeline: New → ETL pipeline, named lakeflow_inventory.
-- Pipeline settings: default catalog = workspace, default schema = silver,
-- and one parameter (Settings → Parameters): source_path = /Volumes/workspace/bronze/lakeflow_raw/
-- Other catalog name? Replace workspace in these values. Nothing in this file needs editing.
-- :source_path is a pipeline parameter (named parameter marker); the value comes from pipeline settings.
-- One pipeline, three schemas: every name below is schema-qualified (bronze. / silver. / gold.) and uses the
-- pipeline's default catalog. It creates only these 7 tables, next to Session 2's tables, and never changes those.

-- BRONZE · a streaming table: keeps every source row, with CSV column types inferred; no quality filtering yet.
-- Each run reads only the files it has not seen yet (tracked in its checkpoint). A full refresh replays all files.
CREATE OR REFRESH STREAMING TABLE bronze.inventory
COMMENT 'Added in Session 4. Raw franchise inventory reports, one row per CSV line, column types inferred, no quality filtering.'
AS SELECT *,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingested_at
FROM STREAM read_files(:source_path, format => 'csv', header => true, inferColumnTypes => true);

-- SILVER · clear types, plus expectations (data quality rules).
-- No ON VIOLATION = warn: keep the row, count it. DROP ROW = leave the row out, count it.
CREATE OR REFRESH STREAMING TABLE silver.inventory (
  CONSTRAINT has_product         EXPECT (product IS NOT NULL)                                       ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_counts EXPECT (baked_units >= 0 AND sold_units >= 0 AND wasted_units >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT waste_within_baked  EXPECT (wasted_units <= baked_units)                               ON VIOLATION DROP ROW,
  CONSTRAINT not_in_future       EXPECT (report_date <= current_date())                             ON VIOLATION DROP ROW,
  CONSTRAINT known_store         EXPECT (franchiseID BETWEEN 3000000 AND 3000047),
  CONSTRAINT counts_add_up       EXPECT (sold_units + wasted_units <= baked_units)
  -- FAIL UPDATE: the first bad row fails this flow and the pipeline update; flows that do not
  -- depend on it may still finish. It records no metrics. Example only, not active:
  -- , CONSTRAINT valid_operation EXPECT (operation IN ('UPSERT', 'DELETE')) ON VIOLATION FAIL UPDATE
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

-- CDC (change data capture) · stores re-send corrected reports and sometimes void one.
-- AUTO CDC keeps the latest report per store + day + product, ordered by submitted_at.
-- SCD Type 1 = only the current version. SCD Type 2 = every version, with __START_AT / __END_AT.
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

-- GOLD · materialized views: a result over all current data, up to date as of their last refresh.
-- They read silver.inventory_current, so every correction and void flows through on the next run.
-- Business rules on the aggregate (warn: keep the store-day, count it). Silver checks single rows, only the new ones of
-- each run; these check the gold result, a whole store-day at a time.
-- Docs note: the materialized view SQL reference says a view with expectations is fully refreshed on each update; the
-- incremental refresh page says one with warn expectations can refresh incrementally. Confirm the counts in rehearsal.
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
FROM silver.inventory_current c
LEFT JOIN samples.bakehouse.sales_franchises f ON c.franchiseID = f.franchiseID
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW gold.waste_by_product
COMMENT 'Added in Session 4. Units baked, sold and wasted per product, with the waste rate in percent.'
AS SELECT product,
  SUM(baked_units) AS baked_units, SUM(sold_units) AS sold_units, SUM(wasted_units) AS wasted_units,
  ROUND(100 * SUM(wasted_units) / SUM(baked_units), 1) AS waste_rate_pct
FROM silver.inventory_current
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW gold.waste_by_supplier
COMMENT 'Added in Session 4. Units wasted per ingredient supplier. Unknown supplier IDs stay visible.'
AS SELECT c.supplierID,
  COALESCE(s.name, 'Unknown supplier') AS supplier_name, s.ingredient,
  SUM(c.baked_units) AS baked_units, SUM(c.wasted_units) AS wasted_units,
  ROUND(100 * SUM(c.wasted_units) / SUM(c.baked_units), 1) AS waste_rate_pct
FROM silver.inventory_current c
LEFT JOIN samples.bakehouse.sales_suppliers s ON c.supplierID = s.supplierID
GROUP BY ALL;
