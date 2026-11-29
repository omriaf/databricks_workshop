-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 3 · Part 2 — A dashboard from one sentence (Genie Code)
-- MAGIC
-- MAGIC **Goal:** build the "Bakehouse Sales" dashboard on top of the Session 2 metric view `workspace.gold.sales_metrics`, without writing SQL.
-- MAGIC
-- MAGIC **Why the metric view and not `gold.sales`?**
-- MAGIC The metric view already defines Units Sold, Purchases and Customers. If the dashboard uses it, every KPI matches the SQL we ran in Session 2 and the answers the Genie Agent gives. If the dashboard aggregated `gold.sales` itself, the dashboard, the SQL and the agent could disagree, for example on how to count customers.
-- MAGIC
-- MAGIC ![Lesson flow](./images/lesson_flow.png)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Create the dashboard
-- MAGIC
-- MAGIC 1. Left sidebar: **+ New → Dashboard**. A blank canvas opens with **Genie Code** in the centre.
-- MAGIC 2. Paste the prompt below. When you type `@`, a picker opens: choose `sales_metrics` (catalog `workspace`, schema `gold`). The agent then reads the metric view's measures, dimensions and synonyms.
-- MAGIC 3. Genie Code shows a **plan**. Click **Allow** on each step (dataset, widgets, filters). You can **Decline** a step and tell it what to change.
-- MAGIC 4. Keep the tab open until it finishes. Switching tabs may interrupt the agent.
-- MAGIC
-- MAGIC **Prompt**
-- MAGIC ```
-- MAGIC Create a one-page sales dashboard for the Bakehouse franchise using @sales_metrics.
-- MAGIC Use only the measures and dimensions defined in this metric view; do not write your own aggregations.
-- MAGIC Top row: KPI counters for Units Sold, Purchases and Customers.
-- MAGIC Second row: Units Sold by Country and Customers by Country, as two horizontal bar charts.
-- MAGIC Third row: a table with Store, City, Country, Units Sold, Purchases and Customers, sorted by Units Sold.
-- MAGIC Add Country and City multi-select filters that apply to all widgets. Title the dashboard "Bakehouse Sales".
-- MAGIC ```
-- MAGIC
-- MAGIC If the `@` picker does not list metric views in your workspace, replace the first line with:
-- MAGIC `Create a one-page sales dashboard for the Bakehouse franchise using the Unity Catalog metric view workspace.gold.sales_metrics.`
-- MAGIC
-- MAGIC **Prompt tips that work well with Genie Code**
-- MAGIC - Name the data source with `@`. The agent then uses the real names, synonyms and comments.
-- MAGIC - Describe the layout row by row. One sentence per row.
-- MAGIC - Say which filters you want and that they apply to all widgets.
-- MAGIC - Say how to sort and format.
-- MAGIC - Ask for one page first. Add pages with follow-up prompts.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Refine with a follow-up
-- MAGIC
-- MAGIC Genie Code keeps the conversation. Paste:
-- MAGIC ```
-- MAGIC Add a second page called "Customers" based on @customer_metrics.
-- MAGIC Show Customers, Frequent Customer Share and Avg Purchases per Customer as KPI counters,
-- MAGIC Customers by Customer Segment as a bar chart, and a table of Customers, Avg Purchases per Customer and Avg Stores Visited by Main Country.
-- MAGIC ```
-- MAGIC `customer_metrics` is the metric view we **added in Session 3** (see `01_Setup_Catch_Up`, Part B). It is built on top of your Session 2 `gold.sales`.
-- MAGIC
-- MAGIC Other follow-ups to try: *"Make the KPI row taller"*, *"Show Frequent Customer Share as a percentage"*, *"Add a Store filter"*.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Publish
-- MAGIC
-- MAGIC 1. Click **Publish** (top right). Keep *Embed credentials* on so viewers can see the charts without table permissions.
-- MAGIC 2. The published view has an **Ask Genie** button. Publishing creates a **companion Genie Agent** limited to the dashboard's datasets. This is the quickest way to get a Genie Agent; in Part 3 we look at a fully curated one.
-- MAGIC    Note: Ask Genie runs with the **viewer's** permissions, not the embedded credentials. A viewer without SELECT on the metric views sees the charts but gets no Genie answers. Demo it as the owner.
-- MAGIC 3. Share the published link.
-- MAGIC
-- MAGIC Published demo dashboard: [Bakehouse Sales](https://dbc-1f8757ee-8948.cloud.databricks.com/sql/dashboardsv3/01f1d83c208d151ab1d0a6b00ebffd64/published?o=7474646866424450)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Fallback — import the finished dashboard
-- MAGIC
-- MAGIC The finished dashboard is exported as `assets/bakehouse_sales.dashboard.json` in this folder. Two ways to recreate it:
-- MAGIC
-- MAGIC **In the UI:** download the file, rename it to `bakehouse_sales.lvdash.json` (the `.lvdash.json` ending tells Databricks it is a dashboard), then Workspace → the folder where you want it → **⋮ → Import** → choose the file. Open it, pick a warehouse and **Publish**.
-- MAGIC
-- MAGIC **With the Databricks CLI** (replace the warehouse id and the path):
-- MAGIC ```
-- MAGIC databricks lakeview create --display-name "Bakehouse Sales" --warehouse-id <WAREHOUSE_ID> \
-- MAGIC   --dataset-catalog workspace --dataset-schema gold \
-- MAGIC   --serialized-dashboard "$(cat bakehouse_sales.dashboard.json)" \
-- MAGIC   --json '{"parent_path": "/Workspace/Users/<you>/dashboards"}'
-- MAGIC ```
-- MAGIC
-- MAGIC The datasets reference the metric views by name (`workspace.gold.sales_metrics` from Session 2 and `workspace.gold.customer_metrics` from Session 3), so the import works in any workspace where Session 2 and `01_Setup_Catch_Up` have been run.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5 · Check: the dashboard and SQL agree
-- MAGIC Run the cell. The numbers must match the KPI counters on the dashboard (with no filters set).

-- COMMAND ----------

SELECT MEASURE(`Units Sold`) AS units_sold,
       MEASURE(Purchases)    AS purchases,
       MEASURE(Customers)    AS customers
FROM workspace.gold.sales_metrics;
