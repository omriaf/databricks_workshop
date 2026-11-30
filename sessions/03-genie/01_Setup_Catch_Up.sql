-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 3 · Setup / catch-up
-- MAGIC
-- MAGIC Session 3 (Genie) starts from what **Session 2** built, and uses it as it is:
-- MAGIC `workspace.gold.sales` (one row per purchase, with store, city and country) and the metric view
-- MAGIC `workspace.gold.sales_metrics` (Units Sold, Purchases, Customers by Store, City, Country).
-- MAGIC
-- MAGIC For Genie we **add three objects to the same `gold` schema**. Each one has a table comment that starts with *Added in Session 3*:
-- MAGIC
-- MAGIC | Object | Built from | Why Session 3 needs it |
-- MAGIC | --- | --- | --- |
-- MAGIC | `gold.store_details` | `samples.bakehouse.sales_franchises` (the franchise master data) | Store size, district and main ingredient supplier. The Session 1 stores file has only name, city and country. |
-- MAGIC | `gold.customer_summary` | `gold.sales` (Session 2) | One row per customer: purchases, units, stores visited. |
-- MAGIC | `gold.customer_metrics` | `gold.customer_summary` | Metric view for customer KPIs: segments, frequent customer share, purchases per customer. |
-- MAGIC
-- MAGIC **How to use this notebook**
-- MAGIC - **You finished Session 2:** run section 0, then **Part B** only. Part A does nothing for you, but it is safe to run.
-- MAGIC - **You skipped Session 2 (or Session 1):** **Run all**. Part A creates the missing Session 1 and 2 objects with the same names and columns, from the built-in `samples.bakehouse` data. No CSV upload is needed.
-- MAGIC
-- MAGIC **Compute:** any serverless SQL warehouse (in Free Edition: *Serverless Starter Warehouse*).
-- MAGIC **Safe to re-run.** Part A only creates objects that do not exist (`IF NOT EXISTS`); it never replaces your Session 1 or 2 work. Part B always rebuilds the three Session 3 objects.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 0 · What do I already have?
-- MAGIC Every row with `missing` is created by this notebook.

-- COMMAND ----------

WITH expected(session, schema_name, table_name) AS (
  VALUES ('1', 'default',           'bakehouse_suppliers'),
         ('1', 'session1_practice', 'bakehouse_transactions'),
         ('1', 'session1_practice', 'bakehouse_stores'),
         ('2', 'bronze',            'transactions'),
         ('2', 'silver',            'transactions'),
         ('2', 'gold',              'sales'),
         ('2', 'gold',              'sales_metrics'),
         ('3', 'gold',              'store_details'),
         ('3', 'gold',              'customer_summary'),
         ('3', 'gold',              'customer_metrics')
)
SELECT e.session, e.schema_name, e.table_name,
       CASE WHEN t.table_name IS NULL THEN 'missing' ELSE 'exists' END AS status
FROM expected e
LEFT JOIN workspace.information_schema.tables t
  ON t.table_schema = e.schema_name AND t.table_name = e.table_name
ORDER BY e.session, e.schema_name, e.table_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part A · Session 1 and 2 objects — created only if missing
-- MAGIC
-- MAGIC Same names, columns and logic as Session 1 and `session2_demo.sql`. The only difference: the data comes from `samples.bakehouse` instead of the uploaded CSV files (the CSVs are an export of the same sample data).

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.session1_practice;
CREATE SCHEMA IF NOT EXISTS workspace.bronze;
CREATE SCHEMA IF NOT EXISTS workspace.silver;
CREATE SCHEMA IF NOT EXISTS workspace.gold;

-- COMMAND ----------

-- Session 1: the suppliers upload and the two practice files
CREATE TABLE IF NOT EXISTS workspace.default.bakehouse_suppliers
COMMENT 'Bakehouse ingredient suppliers (Session 1 upload; copy of samples.bakehouse.sales_suppliers)'
AS SELECT * FROM samples.bakehouse.sales_suppliers;

CREATE TABLE IF NOT EXISTS workspace.session1_practice.bakehouse_transactions
AS SELECT transactionID, customerID, franchiseID, quantity
   FROM samples.bakehouse.sales_transactions;

CREATE TABLE IF NOT EXISTS workspace.session1_practice.bakehouse_stores
AS SELECT franchiseID, name, city, country
   FROM samples.bakehouse.sales_franchises;

-- COMMAND ----------

-- Session 2 · bronze, silver, gold (same queries as session2_demo.sql section 3)
CREATE TABLE IF NOT EXISTS workspace.bronze.transactions
COMMENT 'Raw purchases, loaded as-is from the Session 1 landing files'
AS SELECT CAST(transactionID AS INT)   AS transactionID,
          CAST(customerID AS INT)      AS customerID,
          CAST(franchiseID AS INT)     AS franchiseID,
          CAST(quantity AS INT)        AS quantity,
          CAST(NULL AS STRING)         AS _rescued_data,
          'bakehouse_transactions.csv' AS source_file,
          current_timestamp()          AS ingested_at
   FROM workspace.session1_practice.bakehouse_transactions;

CREATE TABLE IF NOT EXISTS workspace.silver.transactions
COMMENT 'One row per valid purchase, with clear column names'
AS SELECT CAST(transactionID AS BIGINT) AS transaction_id,
          CAST(customerID AS BIGINT)    AS customer_id,
          CAST(franchiseID AS BIGINT)   AS store_id,
          CAST(quantity AS INT)         AS quantity
   FROM workspace.bronze.transactions
   WHERE quantity > 0;

-- Session 2 joins the stores CSV file here; this catch-up uses the Session 1 stores table (same data)
CREATE TABLE IF NOT EXISTS workspace.gold.sales
COMMENT 'Bakehouse sales: one row per purchase with store name, city and country'
AS SELECT t.transaction_id, t.customer_id, t.store_id, t.quantity,
          s.name AS store_name, s.city AS store_city, s.country AS store_country
   FROM workspace.silver.transactions t
   JOIN workspace.session1_practice.bakehouse_stores s
     ON t.store_id = s.franchiseID;

-- COMMAND ----------

-- Session 2 · the metric view (same YAML as the backup in session2_demo.sql section 4)
CREATE VIEW IF NOT EXISTS workspace.gold.sales_metrics
WITH METRICS LANGUAGE YAML
COMMENT 'Bakehouse sales KPIs'
AS $$
version: 1.1
source: workspace.gold.sales
dimensions:
  - name: Store
    expr: store_name
    synonyms: ['franchise', 'branch']
  - name: City
    expr: store_city
  - name: Country
    expr: store_country
measures:
  - name: Units Sold
    expr: SUM(quantity)
    synonyms: ['units', 'items sold']
  - name: Purchases
    expr: COUNT(1)
  - name: Customers
    expr: COUNT(DISTINCT customer_id)
$$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Check the metric view names
-- MAGIC In Session 2 the metric view was created **in the UI**. Session 3 needs exactly these names:
-- MAGIC dimensions `Store`, `City`, `Country` and measures `Units Sold`, `Purchases`, `Customers`.
-- MAGIC
-- MAGIC Run the next cell. If it fails with *cannot be resolved*, one of your names is different: uncomment and run the cell after it. It replaces the metric view with the Session 2 definition (including the Session 2 homework measure *Units per Customer*).

-- COMMAND ----------

SELECT Country, Store, City,
       MEASURE(`Units Sold`) AS units_sold,
       MEASURE(Purchases)    AS purchases,
       MEASURE(Customers)    AS customers
FROM workspace.gold.sales_metrics
GROUP BY ALL
ORDER BY units_sold DESC
LIMIT 5;

-- COMMAND ----------

-- ONLY if the check above failed: select all lines below, uncomment (Cmd/Ctrl + /), and run.
-- CREATE OR REPLACE VIEW workspace.gold.sales_metrics
-- WITH METRICS LANGUAGE YAML
-- COMMENT 'Bakehouse sales KPIs'
-- AS $$
-- version: 1.1
-- source: workspace.gold.sales
-- dimensions:
--   - name: Store
--     expr: store_name
--     synonyms: ['franchise', 'branch']
--   - name: City
--     expr: store_city
--   - name: Country
--     expr: store_country
-- measures:
--   - name: Units Sold
--     expr: SUM(quantity)
--     synonyms: ['units', 'items sold']
--   - name: Purchases
--     expr: COUNT(1)
--   - name: Customers
--     expr: COUNT(DISTINCT customer_id)
--   - name: Units per Customer
--     expr: ROUND(SUM(quantity) / COUNT(DISTINCT customer_id), 1)
-- $$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part B · Added in Session 3 — always rebuilt
-- MAGIC
-- MAGIC Three objects in the same `gold` schema. The table and column comments are written for people **and** for Genie: Genie reads them to understand what each column means.

-- COMMAND ----------

-- 1) Store details: what the Session 1 stores file does not have
CREATE OR REPLACE TABLE workspace.gold.store_details (
  store_id    BIGINT NOT NULL COMMENT 'Store (franchise) ID. Joins to gold.sales.store_id',
  store_name  STRING          COMMENT 'Store name. Not unique: two stores are called Sugar Rush and two Sweet Temptations, so always show the city too',
  store_size  STRING          COMMENT 'Store size class: S, M, L, XL or XXL. L, XL and XXL are large stores',
  district    STRING          COMMENT 'District of the city where the store is',
  supplier_id BIGINT          COMMENT 'Main ingredient supplier. Joins to default.bakehouse_suppliers.supplierID; some ids have no supplier row',
  latitude    DOUBLE          COMMENT 'Store latitude',
  longitude   DOUBLE          COMMENT 'Store longitude'
) COMMENT 'Added in Session 3. Store size, district and main ingredient supplier for each store, from the franchise master data (samples.bakehouse.sales_franchises).';

INSERT INTO workspace.gold.store_details
SELECT franchiseID, name, size, district, supplierID, latitude, longitude
FROM samples.bakehouse.sales_franchises;

-- COMMAND ----------

-- 2) Customer summary: one row per customer, built from the Session 2 gold table
CREATE OR REPLACE TABLE workspace.gold.customer_summary (
  customer_id    BIGINT NOT NULL COMMENT 'Customer ID',
  purchases      BIGINT          COMMENT 'Number of purchases by this customer',
  units          BIGINT          COMMENT 'Units bought by this customer',
  stores_visited BIGINT          COMMENT 'Number of different stores where the customer bought',
  main_country   STRING          COMMENT 'Country where the customer made the most purchases'
) COMMENT 'Added in Session 3. One row per customer, built from gold.sales (Session 2): purchases, units, stores visited and main country.';

INSERT INTO workspace.gold.customer_summary
SELECT customer_id,
       COUNT(*)                   AS purchases,
       SUM(quantity)              AS units,
       COUNT(DISTINCT store_id)   AS stores_visited,
       MODE(store_country, true)  AS main_country
FROM workspace.gold.sales
WHERE customer_id IS NOT NULL
GROUP BY customer_id;

-- COMMAND ----------

-- 3) Customer metrics: the customer KPIs, defined once
CREATE OR REPLACE VIEW workspace.gold.customer_metrics
WITH METRICS LANGUAGE YAML
COMMENT 'Added in Session 3. Bakehouse customer KPIs: customers, segments, purchase frequency, stores visited.'
AS $$
version: 1.1
source: workspace.gold.customer_summary
dimensions:
  - name: Customer Segment
    expr: CASE WHEN purchases >= 13 THEN 'Frequent (13+ purchases)' WHEN purchases >= 9 THEN 'Regular (9-12 purchases)' ELSE 'Occasional (1-8 purchases)' END
    comment: Segment by number of purchases
  - name: Main Country
    expr: main_country
    comment: Country where the customer made the most purchases
measures:
  - name: Customers
    expr: COUNT(1)
    comment: Distinct customers (one row per customer)
  - name: Frequent Customer Share
    expr: ROUND(COUNT_IF(purchases >= 13) / COUNT(1), 3)
    comment: Share of customers with 13 or more purchases
    synonyms: ['loyal customer share', 'share of frequent customers']
  - name: Avg Purchases per Customer
    expr: ROUND(AVG(purchases), 1)
  - name: Avg Stores Visited
    expr: ROUND(AVG(stores_visited), 1)
    comment: Average number of different stores a customer bought in
$$;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check
-- MAGIC Expected after Session 2 (without its homework): **22,157** units, **3,333** purchases, **300** customers, and 30.7 % frequent customers.
-- MAGIC If you did the Session 2 homework (the late file), units and purchases are higher; customers stay at 300.

-- COMMAND ----------

SELECT (SELECT MEASURE(`Units Sold`) FROM workspace.gold.sales_metrics)                AS units_sold,
       (SELECT MEASURE(Purchases)    FROM workspace.gold.sales_metrics)                AS purchases,
       (SELECT MEASURE(Customers)    FROM workspace.gold.sales_metrics)                AS customers,
       (SELECT MEASURE(`Frequent Customer Share`) FROM workspace.gold.customer_metrics) AS frequent_customer_share,
       (SELECT COUNT(*) FROM workspace.gold.store_details)                             AS stores_with_details;
