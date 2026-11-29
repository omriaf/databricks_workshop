-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Session 3 · Part 3 — Inside the Bakehouse Sales Agent
-- MAGIC
-- MAGIC **Open the agent:** [Bakehouse Sales Agent](https://dbc-1f8757ee-8948.cloud.databricks.com/genie/rooms/01f1d83bdf6117f69d0c7678b275e872?o=7474646866424450)
-- MAGIC
-- MAGIC A Genie Agent (formerly *Genie space*) is a curated place where business users ask questions in plain language and get SQL, results and charts back. "Curated" is the key word: **we** choose the data, **we** add the business rules, and **we** test it. This notebook explains what is inside this agent, why each piece is there, and how to create your own copy.
-- MAGIC
-- MAGIC ![Agent data model](./images/agent_data_model.png)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · What is inside, and why
-- MAGIC
-- MAGIC Everything below lives in **Configure** (top right of the agent). The full definition is also saved as `assets/bakehouse_sales_agent.json` in this folder.
-- MAGIC
-- MAGIC | Configure tab | What we put there | Why |
-- MAGIC | --- | --- | --- |
-- MAGIC | **Data** | Metric views `gold.sales_metrics` (Session 2) and `gold.customer_metrics` (added in Session 3). Tables `gold.sales` (Session 2), `gold.store_details` (added in Session 3), `default.bakehouse_suppliers` (Session 1) | KPI questions go to the metric views: one definition of Units Sold, Purchases and Customers. Row-level questions and joins use the tables. |
-- MAGIC | **Instructions → General** | One short text: persona, the data scope (no prices, products or dates), "Customers = distinct customers", "use the metric views for KPIs", the join path, "store names repeat, show the city", what is out of scope | Text is the least precise layer, so it only carries what no other layer can: scope, wording, display rules. |
-- MAGIC | **Instructions → Joins** | `sales.store_id = store_details.store_id` (many-to-one) · `store_details.supplier_id = bakehouse_suppliers.supplierID` (many-to-one) | Genie must not guess join keys. These two joins connect Sessions 1, 2 and 3 in one question. |
-- MAGIC | **Instructions → Filters** | *Large stores* (`store_size IN ('L','XL','XXL')`) · *Bulk purchases* (`quantity >= 10`) | Named filters a business user can say in words ("only large stores", "big purchases"). |
-- MAGIC | **Instructions → Dimensions** | *Store size group* (Large / Small or medium) · *Purchase size* (Small / Medium / Bulk) | Reusable ways to slice that are not columns. |
-- MAGIC | **Instructions → Measures** | *Units per store* · *Bulk purchase share* | Only measures the metric views do **not** define. Units Sold, Purchases and Customers are deliberately **not** repeated here: the Session 2 metric view is the single source. |
-- MAGIC | **Instructions → Example SQL** | 4 question → SQL pairs: customers per country, top store per country, suppliers of the top 5 stores, large vs small stores | Verified answers Genie can reuse and adapt. |
-- MAGIC | **Sample questions** | 6 starter questions shown on the agent's home screen | Tell users what the agent is good at. |
-- MAGIC | **Benchmarks** | 6 questions with expected SQL | A score, not a feeling. Last run before the session: see section 3. |
-- MAGIC
-- MAGIC ![Curation hierarchy](./images/curation_hierarchy.png)
-- MAGIC
-- MAGIC **Rule of thumb:** put each business rule in the most structural layer that can hold it. Comments and metric views first; agent snippets next; text instructions last. The Session 3 tables have column comments for exactly this reason: Genie reads them.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · The three questions we ask live
-- MAGIC
-- MAGIC Ask each one in the agent, then click **Show code**. The cells below show the SQL we expect. The wording may differ; the numbers must match.

-- COMMAND ----------

-- Q1: How many distinct customers bought in each country?
-- Expect: MEASURE(Customers) from the Session 2 metric view. No instruction was needed: the metric view defines it.
SELECT Country, MEASURE(Customers) AS customers, MEASURE(`Units Sold`) AS units_sold
FROM workspace.gold.sales_metrics
GROUP BY ALL
ORDER BY customers DESC;

-- COMMAND ----------

-- Q2: In each country, which store sold the most units?
-- Expect: still the metric view, plus a window function. City is shown because store names repeat.
WITH store_units AS (
  SELECT Country, Store, City, MEASURE(`Units Sold`) AS units_sold
  FROM workspace.gold.sales_metrics
  GROUP BY ALL
)
SELECT Country, Store, City, units_sold
FROM store_units
QUALIFY ROW_NUMBER() OVER (PARTITION BY Country ORDER BY units_sold DESC) = 1
ORDER BY units_sold DESC;

-- COMMAND ----------

-- Q3: Which ingredient suppliers serve our top 5 stores by units sold?
-- Expect: gold.sales -> gold.store_details -> default.bakehouse_suppliers, using the two joins from Configure.
-- Talking point: the two biggest stores (Baked Bliss, Sweet Sinsations) have a supplier id with no supplier row.
-- 21 of the 48 stores are like this. Data quality is visible, not hidden.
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
-- MAGIC **Also try live:**
-- MAGIC - *"What was our revenue last week?"* The data has no prices and no dates. The agent should say so and offer units or purchases instead. Scope is in the general instruction.
-- MAGIC - *"How many employees work in Tokyo?"* Outside the data: the agent should decline.
-- MAGIC
-- MAGIC **Feedback loop:** every answer has thumbs up / down. Space editors see the feedback in **Monitoring**, can re-run a user's question and turn a corrected answer into an Example SQL. This is how an agent gets better over time.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Benchmarks — how the score is made
-- MAGIC
-- MAGIC **Configure → Benchmarks** holds questions with an expected SQL answer. **Run benchmarks** asks the agent every question and compares the **results** (not the SQL text) with the expected results. A judge marks each one correct or not, with a reason.
-- MAGIC
-- MAGIC What we learned while building this agent: the first run scored **4 / 6**. The failures were ours, not the agent's: the expected SQL returned an extra column the question did not ask for, so the judge reported *missing columns*. Lesson: **expected SQL must answer exactly the question, nothing more.**
-- MAGIC
-- MAGIC Last run before the session (18 November 2026, on the Session 2 data): **6 / 6 correct**.
-- MAGIC
-- MAGIC | # | Benchmark question | Expected SQL in one line |
-- MAGIC | --- | --- | --- |
-- MAGIC | 1 | What is the total number of units sold? | ``SELECT MEASURE(`Units Sold`) FROM sales_metrics`` |
-- MAGIC | 2 | How many distinct customers bought in each city? | `MEASURE(Customers)` by `City` |
-- MAGIC | 3 | Which store sold the most units? | ``MEASURE(`Units Sold`)`` by Store and City, `LIMIT 1` |
-- MAGIC | 4 | How many purchases were made in each country? | `MEASURE(Purchases)` by `Country` |
-- MAGIC | 5 | What share of our customers are frequent customers? | ``MEASURE(`Frequent Customer Share`)`` from customer_metrics |
-- MAGIC | 6 | Which suppliers deliver to the five stores with the most units sold? | the three-table join above |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Create your own copy of the agent
-- MAGIC
-- MAGIC Prerequisite: Session 2 done (or `01_Setup_Catch_Up` Part A) **and** `01_Setup_Catch_Up` Part B, which adds `gold.store_details`, `gold.customer_summary` and `gold.customer_metrics`. Two ways:
-- MAGIC
-- MAGIC ### A · With the Databricks CLI (2 minutes)
-- MAGIC Download `assets/bakehouse_sales_agent.json` from this folder (or from the session's GitHub folder). In a terminal where the Databricks CLI is logged in to your workspace, in the folder with the file, run (replace `<your email>`):
-- MAGIC ```
-- MAGIC WH=$(databricks warehouses list -o json | jq -r '.[0].id')
-- MAGIC jq -n --arg wh "$WH" --arg path "/Workspace/Users/<your email>" --rawfile space bakehouse_sales_agent.json \
-- MAGIC   '{warehouse_id: $wh, title: "Bakehouse Sales Agent", parent_path: $path, serialized_space: $space,
-- MAGIC     description: "Bakehouse units, customers, stores and suppliers (Session 3)"}' > create_agent_request.json
-- MAGIC databricks genie create-space --json @create_agent_request.json
-- MAGIC ```
-- MAGIC The command prints the new `space_id`. Open **Genie** in the sidebar: the agent is listed.
-- MAGIC
-- MAGIC ### B · In the UI (10 minutes, no CLI)
-- MAGIC 1. **+ New → Genie agent**. Name it *Bakehouse Sales Agent*. Pick your SQL warehouse.
-- MAGIC 2. **Data**: add `workspace.gold.sales_metrics`, `workspace.gold.customer_metrics`, `workspace.gold.sales`, `workspace.gold.store_details`, `workspace.default.bakehouse_suppliers`.
-- MAGIC 3. **Instructions → General**: paste the text from the `text_instructions` block of the JSON (one paragraph per line).
-- MAGIC 4. **Instructions → Joins**: add the two joins from the table in section 1 (both many-to-one).
-- MAGIC 5. **Instructions → Filters / Dimensions / Measures**: add the six snippets from section 1 (copy the SQL from the JSON).
-- MAGIC 6. **Instructions → Example SQL**: add the four question → SQL pairs from the JSON.
-- MAGIC 7. **Sample questions** and **Benchmarks**: copy from the JSON. Click **Run benchmarks**.
-- MAGIC
-- MAGIC Either way, finish with the homework in `04_Wrap_Up_and_Homework`: add one benchmark question of your own.
