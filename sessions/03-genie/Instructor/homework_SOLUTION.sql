-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 3 · Homework — instructor solutions
-- MAGIC
-- MAGIC ## Task 1 · Units per Purchase
-- MAGIC Participants add the measure in the UI (**Catalog → gold → sales_metrics → Edit**). The cell below is the SQL equivalent: the Session 2 metric view, including the Session 2 homework measure *Units per Customer*, plus the new measure.
-- MAGIC
-- MAGIC **Do not run it in the shared presenter workspace**: `gold.sales_metrics` there belongs to the Session 2 presenter. Run it only in your own workspace.
-- MAGIC
-- MAGIC **Expected SQL change in the agent:**
-- MAGIC - Before: the agent computes it itself, for example `SUM(quantity) / COUNT(1)` on `gold.sales`, or ``MEASURE(`Units Sold`) / MEASURE(Purchases)``.
-- MAGIC - After: ``MEASURE(`Units per Purchase`)`` from `gold.sales_metrics`.
-- MAGIC
-- MAGIC **Why the agent follows:** the agent reads the metric view at question time. A new measure in Unity Catalog is visible to every dashboard and every agent immediately. No agent change, no re-deploy. This is the curation hierarchy in action: a rule in the metric view beats a rule in the agent.
-- MAGIC
-- MAGIC Expected values (Session 2 without its homework): 6.65 units per purchase overall; by country from 5.19 (Japan) to 35.14 (Italy). Italy and Sweden are high because each has only one store, and those two are the biggest stores by units.

-- COMMAND ----------

CREATE OR REPLACE VIEW workspace.gold.sales_metrics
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
  - name: Units per Customer
    expr: ROUND(SUM(quantity) / COUNT(DISTINCT customer_id), 1)
  - name: Units per Purchase
    expr: ROUND(SUM(quantity) / COUNT(1), 2)
    comment: Average number of units in one purchase
    synonyms: ['average basket size', 'units per basket']
$$;

-- COMMAND ----------

SELECT Country,
       MEASURE(`Units Sold`)         AS units_sold,
       MEASURE(Purchases)            AS purchases,
       MEASURE(`Units per Purchase`) AS units_per_purchase
FROM workspace.gold.sales_metrics
GROUP BY ALL
ORDER BY units_per_purchase DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 2 · A benchmark question of your own
-- MAGIC Any question with a verifiable SQL answer works. Example to add under **Configure → Benchmarks**:
-- MAGIC
-- MAGIC **Question:** *How many purchases were made in Tokyo?*
-- MAGIC
-- MAGIC **Expected SQL:**

-- COMMAND ----------

SELECT MEASURE(Purchases) AS purchases
FROM workspace.gold.sales_metrics
WHERE City = 'Tokyo';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Expected score after **Run benchmarks**: 7 of 7 (the 6 shipped questions plus this one). A benchmark is marked correct when the agent's result matches the expected SQL's result, not when the SQL text is identical. Keep the expected SQL to exactly the columns the question asks for.
-- MAGIC
-- MAGIC ## Task 3 · Genie One with and without an agent
-- MAGIC
-- MAGIC Typical outcome for *"Which country has the most units per customer?"*:
-- MAGIC - **Without an agent**, Genie One searches Unity Catalog and often picks the Session 1 tables (`session1_practice.bakehouse_transactions` joined to `bakehouse_stores`) or `gold.sales`, and writes its own `SUM(quantity) / COUNT(DISTINCT customerID)`.
-- MAGIC - **With the Bakehouse Sales Agent**, the SQL uses the Session 2 metric view: ``MEASURE(`Units per Customer`)`` if the participant did the Session 2 homework, otherwise ``MEASURE(`Units Sold`) / MEASURE(Customers)``.
-- MAGIC
-- MAGIC Both numbers are usually equal on this clean sample data (Italy is first: one very large store and few customers). The point is **trust and repeatability**: the agent version uses the governed definitions from Session 2, so it stays correct when a definition changes. That is the one to use in a board meeting.
