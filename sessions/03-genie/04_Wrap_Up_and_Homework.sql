-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 3 · Wrap-up and homework
-- MAGIC
-- MAGIC ![Lesson flow](./images/lesson_flow.png)
-- MAGIC
-- MAGIC ## What we built in three sessions
-- MAGIC
-- MAGIC | Session | We built | Why it matters today |
-- MAGIC | --- | --- | --- |
-- MAGIC | 1 · Getting started | A CSV became the governed table `default.bakehouse_suppliers`; the practice files became `session1_practice.bakehouse_transactions` and `bakehouse_stores`; first Genie Code prompt in a notebook | The Genie Agent uses the suppliers table to answer "which suppliers serve our top stores?" |
-- MAGIC | 2 · SQL warehouses | `bronze.transactions` → `silver.transactions` → `gold.sales`, and the **metric view** `gold.sales_metrics` (Units Sold, Purchases, Customers by Store, City, Country) | The metric view defines each KPI once, so SQL, the dashboard and Genie agree |
-- MAGIC | 3 · Genie | Added `gold.store_details`, `gold.customer_summary` and the metric view `gold.customer_metrics`; a dashboard from one sentence (**Genie Code**); a curated **Genie Agent** with joins, filters, measures and benchmarks; **Genie One** as the one front door | Business users ask in plain language and get governed, repeatable answers |
-- MAGIC
-- MAGIC ## The one idea to remember
-- MAGIC
-- MAGIC ![Curation hierarchy](./images/curation_hierarchy.png)
-- MAGIC
-- MAGIC Put each business rule in the **most structural layer** that can hold it:
-- MAGIC 1. Unity Catalog comments and keys
-- MAGIC 2. Metric views
-- MAGIC 3. Agent SQL snippets (joins, filters, dimensions, measures)
-- MAGIC 4. Example SQL
-- MAGIC 5. Text instructions (last resort)
-- MAGIC
-- MAGIC Then **test** with benchmarks. A rule in a metric view helps every dashboard and every agent. A rule in a text instruction helps one agent and may be misread.
-- MAGIC
-- MAGIC ## Live assets from today
-- MAGIC - [Bakehouse Sales dashboard](https://dbc-1f8757ee-8948.cloud.databricks.com/sql/dashboardsv3/01f1d83c208d151ab1d0a6b00ebffd64/published?o=7474646866424450)
-- MAGIC - [Bakehouse Sales Agent](https://dbc-1f8757ee-8948.cloud.databricks.com/genie/rooms/01f1d83bdf6117f69d0c7678b275e872?o=7474646866424450)
-- MAGIC - Genie One: left sidebar → **Genie**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Homework (about 30 minutes, in your own Free Edition workspace)
-- MAGIC
-- MAGIC Prerequisite: Session 2 finished, and `01_Setup_Catch_Up` run (Part B adds the Session 3 objects).
-- MAGIC
-- MAGIC ### Task 1 · Teach the metric view a new measure, watch Genie follow (10 min)
-- MAGIC 1. **Before you change anything**, ask your Genie Agent: *"What is the average number of units per purchase in each country?"* Click **Show code** and keep the SQL.
-- MAGIC 2. Add a measure **Units per Purchase** to the Session 2 metric view `workspace.gold.sales_metrics`: the units sold divided by the number of purchases, rounded to 2 decimals. Do it in the UI, like in Session 2: **Catalog → workspace → gold → sales_metrics → Edit**.
-- MAGIC 3. Ask the same question again and compare the SQL. You changed nothing in the agent. Why is its SQL different now? Write one sentence.
-- MAGIC
-- MAGIC Hint: a measure needs a **name** and an **expression**, for example `ROUND(SUM(quantity) / COUNT(1), 2)`.
-- MAGIC
-- MAGIC ### Task 2 · Create your own agent from the definition file (10 min)
-- MAGIC Follow section 4 of `03_Genie_Agent` to create a copy of the Bakehouse Sales Agent in your workspace (CLI command, or the manual UI path).
-- MAGIC Then add **one benchmark question of your own** with its expected SQL under **Configure → Benchmarks**, and run the benchmarks. What was the score?
-- MAGIC
-- MAGIC ### Task 3 · Genie One with and without an agent (10 min)
-- MAGIC In Genie One ask *"Which country has the most units per customer?"* twice: once with no agent selected, once with your Bakehouse agent selected.
-- MAGIC Compare the two SQL statements. Which tables did each one use? Which one would you trust in a board meeting, and why?
-- MAGIC
-- MAGIC ### Optional · Dashboard follow-ups
-- MAGIC Open your dashboard, open the Genie Code side panel, and ask for: a KPI counter for your new *Units per Purchase* measure, a Store filter, and a bar chart of Purchases by City.
-- MAGIC
-- MAGIC Solutions for the instructor are in `Instructor/homework_SOLUTION`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check yourself
-- MAGIC Run the cell. After Task 1 it returns one row per country with your new measure. Before Task 1 it fails with *cannot be resolved*, which is expected.

-- COMMAND ----------

SELECT Country,
       MEASURE(`Units Sold`)        AS units_sold,
       MEASURE(Purchases)           AS purchases,
       MEASURE(`Units per Purchase`) AS units_per_purchase
FROM workspace.gold.sales_metrics
GROUP BY ALL
ORDER BY units_per_purchase DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Next session · 4 — From Raw to Trusted: Lakeflow and Declarative Pipelines (15 December 2026)
-- MAGIC
-- MAGIC In Session 2 we built bronze → silver → gold by hand, one query per layer. In Session 4 the same medallion becomes a **declarative pipeline**: you describe the tables and their quality rules, Lakeflow runs them, tracks dependencies and keeps data quality metrics.
-- MAGIC The metric views and the Genie Agent from today sit on top of the gold tables, so they keep working when the pipeline replaces the hand-written queries.
-- MAGIC
-- MAGIC Bring: your Free Edition workspace with the Session 1 files in `/Volumes/workspace/session1_practice/source_files/` and the gold tables from Sessions 2 and 3.
