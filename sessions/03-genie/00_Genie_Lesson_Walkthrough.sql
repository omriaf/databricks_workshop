-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 3 · Just Ask Genie — presenter walkthrough
-- MAGIC
-- MAGIC **Bring Business Insights with Natural Language · 1 December 2026 · 45 minutes**
-- MAGIC
-- MAGIC This notebook drives the lesson. Keep it open in one tab and the live assets in other tabs.
-- MAGIC Each step has: a diagram, **What we do** (clicks), **What we say** (the message), a **Jump to** link, and where useful a SQL cell to run live.
-- MAGIC
-- MAGIC | Min | Step | Live asset | Jump to |
-- MAGIC | --- | --- | --- | --- |
-- MAGIC | 0-5 | 1 · Recap: from the Session 2 metric view to a question | this notebook | below |
-- MAGIC | 5-15 | 2 · Build a dashboard with Genie Code | new AI/BI dashboard | [02_Dashboard_with_Genie_Code](./02_Dashboard_with_Genie_Code) · [published dashboard](https://dbc-1f8757ee-8948.cloud.databricks.com/sql/dashboardsv3/01f1d83c208d151ab1d0a6b00ebffd64/published?o=7474646866424450) |
-- MAGIC | 15-30 | 3 · Walk through the Genie Agent | Bakehouse Sales Agent | [03_Genie_Agent](./03_Genie_Agent) · [open the agent](https://dbc-1f8757ee-8948.cloud.databricks.com/genie/rooms/01f1d83bdf6117f69d0c7678b275e872?o=7474646866424450) |
-- MAGIC | 30-40 | 4 · Genie One: the one front door | Genie One (left sidebar → **Genie**) | below |
-- MAGIC | 40-45 | 5 · Wrap-up and homework | notebook | [04_Wrap_Up_and_Homework](./04_Wrap_Up_and_Homework) |
-- MAGIC
-- MAGIC **What we build on, and what we add**
-- MAGIC
-- MAGIC | From | Object | Used for |
-- MAGIC | --- | --- | --- |
-- MAGIC | Session 1 | `default.bakehouse_suppliers` | Which ingredient supplier serves a store |
-- MAGIC | Session 2 | `gold.sales` · metric view `gold.sales_metrics` (Units Sold, Purchases, Customers by Store, City, Country) | Dashboard page 1, every sales KPI in the agent |
-- MAGIC | **Added in Session 3** | `gold.store_details` · `gold.customer_summary` · metric view `gold.customer_metrics` | Store size and supplier link; customer segments and frequency |
-- MAGIC
-- MAGIC The three Session 3 objects live in the same `gold` schema. Their table comments start with *Added in Session 3*. [01_Setup_Catch_Up](./01_Setup_Catch_Up) creates them.
-- MAGIC
-- MAGIC **Compute for this notebook:** the *Serverless Starter Warehouse* (or any serverless SQL warehouse).
-- MAGIC
-- MAGIC ![Lesson flow](./images/lesson_flow.png)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Before the session — presenter checklist (10 min)
-- MAGIC
-- MAGIC 1. Start the *Serverless Starter Warehouse* so the first query is fast.
-- MAGIC 2. Run section 0 of [01_Setup_Catch_Up](./01_Setup_Catch_Up). All 10 rows must say `exists`. If a Session 3 row is missing, run Part B of that notebook (under a minute). Do not change the Session 1 and 2 objects: they belong to the earlier sessions.
-- MAGIC 3. Open the [Bakehouse Sales Agent](https://dbc-1f8757ee-8948.cloud.databricks.com/genie/rooms/01f1d83bdf6117f69d0c7678b275e872?o=7474646866424450) and ask one question, so the warehouse and the agent are warm.
-- MAGIC 4. Open the [published dashboard](https://dbc-1f8757ee-8948.cloud.databricks.com/sql/dashboardsv3/01f1d83c208d151ab1d0a6b00ebffd64/published?o=7474646866424450) in a tab: this is the fallback if Genie Code is slow.
-- MAGIC 5. Open **Genie** from the left sidebar (Genie One) in a tab and check the Bakehouse Sales Agent appears there. **Rehearse Step 4.2** (a question with no agent selected): if Genie One in this workspace only routes to agents instead of answering over Unity Catalog directly, change Step 4.2 to "ask Genie One which agent can answer this". Also confirm the exact UI labels once (**+ New → Genie agent**, **Allow / Decline**, the Configure tab names, the benchmark verdict wording).
-- MAGIC 6. Open a new browser tab on **+ New → Dashboard** and leave it empty, ready for Step 2.
-- MAGIC 7. Close Slack and notifications. Zoom the browser to 125 %.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 1 · Recap — where Session 2 left us (0-5 min)
-- MAGIC
-- MAGIC Three short cells: the Session 2 metric view (1a), the same question **without** it (1b), and the metric view again (1c). Then the Genie family (1d).
-- MAGIC
-- MAGIC ### 1a · The Session 2 metric view
-- MAGIC
-- MAGIC **What we do:** run the cell below.
-- MAGIC
-- MAGIC **What we say**
-- MAGIC - Session 2 ended with a **metric view**, `gold.sales_metrics`: Units Sold, Purchases and Customers, defined once, sliced by Store, City and Country.
-- MAGIC - We select dimensions like columns and wrap measures in `MEASURE()`. We never write the formula: the metric view holds it.

-- COMMAND ----------

-- 1a · The Session 2 metric view: one definition of Units Sold, Purchases and Customers
SELECT Country,
       MEASURE(`Units Sold`) AS units_sold,
       MEASURE(Purchases)    AS purchases,
       MEASURE(Customers)    AS customers
FROM workspace.gold.sales_metrics
GROUP BY ALL
ORDER BY units_sold DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1b · The same question without the metric view
-- MAGIC
-- MAGIC **What we do:** run the cell below. It answers *"How many customers do we have?"* three ways, in plain SQL on `gold.sales`, the way three analysts might write it.
-- MAGIC
-- MAGIC | Column | How it is written | Result | Why |
-- MAGIC | --- | --- | --- | --- |
-- MAGIC | `rows_counted` | `COUNT(customer_id)` | 3,333 | Counts purchases, not people |
-- MAGIC | `countries_added_up` | A report by country with `COUNT(DISTINCT customer_id)`, then the column added up | 1,171 | A customer buys in about 4 countries (up to 7), so each country counts them once |
-- MAGIC | `distinct_customers` | `COUNT(DISTINCT customer_id)` on all rows | 300 | Correct |
-- MAGIC
-- MAGIC **What we say**
-- MAGIC - Same table, same question, three answers. All three queries run without an error, so nobody notices.
-- MAGIC - The second one is the mistake we all make in Excel: take a report by country and add up the Customers column. Units add up across countries; distinct customers do not.
-- MAGIC - If someone asks how one customer buys in 4 countries in 17 days: the sample data is synthetic.

-- COMMAND ----------

-- 1b · Without the metric view: three ways to answer "How many customers do we have?"
WITH country_report AS (                -- a report by country, as you might export it to Excel
  SELECT store_country,
         COUNT(DISTINCT customer_id) AS customers
  FROM workspace.gold.sales
  GROUP BY store_country
)
SELECT (SELECT COUNT(customer_id)          FROM workspace.gold.sales) AS rows_counted,        -- 3,333: counts purchases
       (SELECT SUM(customers)              FROM country_report)       AS countries_added_up,  -- 1,171: counts a customer once per country
       (SELECT COUNT(DISTINCT customer_id) FROM workspace.gold.sales) AS distinct_customers;  -- 300: correct

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1c · With the metric view
-- MAGIC
-- MAGIC **What we do:** run the cell below. One answer: 300. Then scroll back to the result of 1a: each country's number is right too.
-- MAGIC
-- MAGIC **What we say: why the metric view matters**
-- MAGIC - **One definition.** *Customers = COUNT(DISTINCT customer_id)* was written once, in Session 2. Nobody can pick a different formula by accident.
-- MAGIC - **Right at every level.** The metric view computes the distinct count at the level you ask for: total, country, city or store. It never adds up numbers that must not be added up.
-- MAGIC - **Every tool gets the same number.** SQL, the dashboard and Genie all use this definition. Change it once (for example, to exclude test customers) and every tool follows.
-- MAGIC - **This is what Genie needs.** Without a metric view, Genie writes its own SQL from the tables, and it could write any of the three queries in 1b. With the metric view, it uses `MEASURE(Customers)`. That is today's lesson.

-- COMMAND ----------

-- 1c · With the metric view: one answer, at any level
SELECT MEASURE(Customers) AS customers
FROM workspace.gold.sales_metrics;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1d · Today's question: the Genie family
-- MAGIC
-- MAGIC ![Genie family](./images/genie_family.png)
-- MAGIC
-- MAGIC **What we say**
-- MAGIC - The question for today: **how does a franchise manager who cannot write SQL get this number?** Three answers, three members of the Genie family:
-- MAGIC   - **Genie Code** — the coding agent for builders. We use it to build a dashboard from a sentence.
-- MAGIC   - **Genie Agent** — curated data + business rules, so business users get trusted answers.
-- MAGIC   - **Genie One** — the one front door for business users: dashboards, agents and questions in one place.
-- MAGIC - All three read the **same metric view**. Define once, reuse everywhere.
-- MAGIC - For today we added three small objects to `gold` (table at the top). Everything else is exactly what you built in Sessions 1 and 2.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 2 · Build a dashboard with Genie Code (5-15 min)
-- MAGIC
-- MAGIC **Jump to:** [02_Dashboard_with_Genie_Code](./02_Dashboard_with_Genie_Code) (prompts and fallback) · [published dashboard](https://dbc-1f8757ee-8948.cloud.databricks.com/sql/dashboardsv3/01f1d83c208d151ab1d0a6b00ebffd64/published?o=7474646866424450)
-- MAGIC
-- MAGIC **What we do**
-- MAGIC 1. Switch to the empty dashboard tab (**+ New → Dashboard**). Genie Code appears in the middle of the canvas.
-- MAGIC 2. Paste the prompt below. Type `@` and pick `sales_metrics` from the list so the agent sees the Session 2 metric view.
-- MAGIC 3. The agent **plans** first. Read the plan aloud, then **Allow** each step. It creates a dataset, KPI counters, charts and filters.
-- MAGIC 4. **Only if ahead of time** (Genie Code builds often take 2-4 minutes per prompt): paste the follow-up prompt to add a Customers page from `customer_metrics` (added in Session 3).
-- MAGIC 5. Click **Publish**. Mention the companion Genie Agent that publishing creates ("Ask Genie" button). Ask Genie runs with the viewer's own permissions.
-- MAGIC 6. Default path if Genie Code is still building at minute 13: switch to the [published dashboard](https://dbc-1f8757ee-8948.cloud.databricks.com/sql/dashboardsv3/01f1d83c208d151ab1d0a6b00ebffd64/published?o=7474646866424450) built earlier and continue the story there.
-- MAGIC
-- MAGIC **Main prompt** (copy as is; if `@` does not offer the metric view, use the variant below):
-- MAGIC ```
-- MAGIC Create a one-page sales dashboard for the Bakehouse franchise using @sales_metrics.
-- MAGIC Use only the measures and dimensions defined in this metric view; do not write your own aggregations.
-- MAGIC Top row: KPI counters for Units Sold, Purchases and Customers.
-- MAGIC Second row: Units Sold by Country and Customers by Country, as two horizontal bar charts.
-- MAGIC Third row: a table with Store, City, Country, Units Sold, Purchases and Customers, sorted by Units Sold.
-- MAGIC Add Country and City multi-select filters that apply to all widgets. Title the dashboard "Bakehouse Sales".
-- MAGIC ```
-- MAGIC
-- MAGIC **Variant without `@`:** replace the first line with
-- MAGIC `Create a one-page sales dashboard for the Bakehouse franchise using the Unity Catalog metric view workspace.gold.sales_metrics.`
-- MAGIC
-- MAGIC **Follow-up prompt**
-- MAGIC ```
-- MAGIC Add a second page called "Customers" based on @customer_metrics.
-- MAGIC Show Customers, Frequent Customer Share and Avg Purchases per Customer as KPI counters,
-- MAGIC Customers by Customer Segment as a bar chart, and a table of Customers, Avg Purchases per Customer and Avg Stores Visited by Main Country.
-- MAGIC ```
-- MAGIC
-- MAGIC **What we say**
-- MAGIC - I did not write one line of SQL. Genie Code read the metric view from Session 2: its measures, dimensions and synonyms.
-- MAGIC - The KPI numbers are the same as the query we ran in Step 1, because both use ``MEASURE(`Units Sold`)`` and `MEASURE(Customers)`. Dashboards do not re-invent the KPI.
-- MAGIC - The Customers bar chart by country shows the correct distinct count, not the trap number.
-- MAGIC - Genie Code asks before it changes anything (**Allow / Decline**). Keep the tab open while it works.
-- MAGIC - Publishing gives viewers a read-only link and an **Ask Genie** button: a companion agent limited to the dashboard's datasets.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 3 · Walk through the Genie Agent (15-30 min)
-- MAGIC
-- MAGIC **Jump to:** [open the Bakehouse Sales Agent](https://dbc-1f8757ee-8948.cloud.databricks.com/genie/rooms/01f1d83bdf6117f69d0c7678b275e872?o=7474646866424450) · [03_Genie_Agent](./03_Genie_Agent) (what is inside and why)
-- MAGIC
-- MAGIC ![Agent data model](./images/agent_data_model.png)
-- MAGIC
-- MAGIC **What we do**
-- MAGIC 1. Open the agent. Point at the **sample questions** on the start screen.
-- MAGIC 2. Ask the three questions below, one by one. After each answer click **Show code** and read the SQL.
-- MAGIC 3. Open **Configure** (top right). Walk through the tabs in this order: **Data** (2 metric views + 3 tables) → **Instructions**: General instructions, Joins, Filters, Dimensions, Measures, Example SQL → **Benchmarks** (6 questions, the score from the last run).
-- MAGIC 4. Back in the chat, ask two questions outside the data: *"What was our revenue last week?"* (there are no prices or dates in this data) and *"How many employees work in Tokyo?"*. The agent should say it cannot answer, and why.
-- MAGIC
-- MAGIC **The three live questions**
-- MAGIC | # | Ask | What to point out in the SQL |
-- MAGIC | --- | --- | --- |
-- MAGIC | 1 | *How many distinct customers bought in each country?* | `MEASURE(Customers)` on the Session 2 metric view: the trap from Step 1 is avoided without any rule in the agent. |
-- MAGIC | 2 | *In each country, which store sold the most units?* | Still the metric view, now with a window function. The agent writes the hard SQL, and shows the city because two store names repeat. |
-- MAGIC | 3 | *Which ingredient suppliers serve our top 5 stores by units sold?* | A join across three sessions: `gold.sales` (Session 2) → `gold.store_details` (added today) → `default.bakehouse_suppliers` (your Session 1 upload). The join path comes from the agent's **Joins**. Two of the top 5 stores have no supplier row: data quality is visible, not hidden. |
-- MAGIC
-- MAGIC **What we say**
-- MAGIC - A Genie Agent is **curated**: we choose the data, we add business rules, we test it with benchmarks. That is what makes the answers trusted.
-- MAGIC - The curation hierarchy (below): put each rule in the most structural layer that can hold it. Comments and metric views first, text instructions last.
-- MAGIC - The agent did not need a rule for "customers": the Session 2 metric view already defines it. Good data modelling means fewer instructions.
-- MAGIC - Benchmarks turn "it feels right" into a score you can show your manager.
-- MAGIC
-- MAGIC ![Curation hierarchy](./images/curation_hierarchy.png)

-- COMMAND ----------

-- What the agent should produce for question 3 (run this if you want to compare)
WITH top_stores AS (
  SELECT store_id, store_name, store_city, SUM(quantity) AS units_sold
  FROM workspace.gold.sales
  GROUP BY ALL
  ORDER BY units_sold DESC
  LIMIT 5
)
SELECT t.store_name, t.store_city, t.units_sold, sup.name AS supplier_name, sup.ingredient
FROM top_stores t
LEFT JOIN workspace.gold.store_details d            ON t.store_id = d.store_id
LEFT JOIN workspace.default.bakehouse_suppliers sup ON d.supplier_id = sup.supplierID
ORDER BY t.units_sold DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 4 · Genie One — the one front door (30-40 min)
-- MAGIC
-- MAGIC **Jump to:** left sidebar → **Genie** (Genie One home)
-- MAGIC
-- MAGIC ![Genie One flow](./images/genie_one_flow.png)
-- MAGIC
-- MAGIC **What we do**
-- MAGIC 1. Open Genie One from the sidebar. Show the home page: recent dashboards, available agents, the question box.
-- MAGIC 2. Ask **without choosing an agent**: *How many customers do we have per country?* Show which tables Genie One picked (often the Session 1 practice tables or `gold.sales`) and the SQL.
-- MAGIC 3. Ask the **same question with the Bakehouse Sales Agent** selected (use `@` or pick it from the list). Compare the SQL: the agent version uses the Session 2 metric view.
-- MAGIC 4. Ask: *Show me the Bakehouse Sales dashboard.* Open the dashboard from inside Genie One.
-- MAGIC 5. Ask a follow-up in the same thread: *Only for Japan, by store.*
-- MAGIC
-- MAGIC **What we say**
-- MAGIC - Business users should not have to know where a dashboard lives or which agent to pick. Genie One is **one place** for all of it.
-- MAGIC - Without an agent, Genie One searches Unity Catalog itself: fast, but it may pick a raw table and write its own definition, like any of the three queries in Step 1b. With an agent, the answer is governed and repeatable.
-- MAGIC - This is why Sessions 1-3 were built in this order: files → tables → bronze/silver/gold → metric view → agent → one front door. Governance is what makes "just ask" safe.
-- MAGIC - Everything respects Unity Catalog permissions: a user sees only the data they are allowed to see (Session 5 goes deeper).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 5 · Wrap-up and homework (40-45 min)
-- MAGIC
-- MAGIC **Jump to:** [04_Wrap_Up_and_Homework](./04_Wrap_Up_and_Homework)
-- MAGIC
-- MAGIC **What we say**
-- MAGIC - Three sessions, one chain: CSV files became governed tables, the tables became bronze, silver and gold, the gold table became a metric view, and the metric view now answers questions in a dashboard, an agent and Genie One.
-- MAGIC - Homework: add one measure, *Units per Purchase*, to the Session 2 metric view, and watch the agent use it without any change to the agent.
-- MAGIC - Next session (4, 15 December): Lakeflow Declarative Pipelines. The medallion we built by hand becomes a declarative, scheduled pipeline, and the agent keeps working on top of it.
-- MAGIC
-- MAGIC **Links to share in the chat**
-- MAGIC - Session folder: https://dbc-1f8757ee-8948.cloud.databricks.com/browse/folders/2218920258612843?o=7474646866424450
-- MAGIC - Participant guide: https://github.com/omriaf/databricks_workshop/tree/main/sessions/03-genie