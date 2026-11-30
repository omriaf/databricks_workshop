# Session 3 — Just Ask Genie

**Bring Business Insights with Natural Language · 1 December 2026 · 45 minutes · Presented in Hebrew**

[← All sessions](../../README.md#sessions) · [← Session 2](../02-sql/README.md) · [Next: Lakeflow →](../04-lakeflow/README.md)

Turn the Bakehouse data and metric views from Session 2 into a dashboard with **Genie Code**, explore a curated **Genie Agent**, and compare answers through **Genie One**. The same governed definitions of units, purchases and customers are used across SQL, dashboards and natural-language questions.

Use your own Free Edition workspace. All examples use synthetic Bakehouse data; no company data or connection is needed.

## Session notebooks

| Notebook | Use it for |
|---|---|
| [01 — Setup / catch-up](01_Setup_Catch_Up.sql) | Check your Session 1–2 objects and add the Session 3 store details, customer summary and customer metric view. If you missed earlier sessions, create the missing objects from `samples.bakehouse`. |
| [02 — Dashboard with Genie Code](02_Dashboard_with_Genie_Code.sql) | Build and refine a dashboard from prompts, publish it, and compare its KPIs with SQL. |
| [03 — Genie Agent](03_Genie_Agent.sql) | Explore data sources, business rules, joins, sample questions and benchmarks; create your own agent. |
| [04 — Wrap-up and homework](04_Wrap_Up_and_Homework.sql) | Review the lesson and complete three short practice tasks, about 30 minutes in total. |

Open a notebook above and select **Download raw file**. In Databricks, choose **Workspace → Import → File** and import the `.sql` file. The files contain both SQL cells and Markdown explanations. Use a serverless SQL warehouse for the SQL cells.

Start with **01**: if you completed Session 2, run section 0 and Part B. Otherwise, run the whole setup notebook. If your catalog is not named `workspace`, update the catalog references in the notebooks and JSON definitions to match your environment.

## Dashboard, agent and diagrams

| File or folder | Use it for |
|---|---|
| [Bakehouse Sales.lvdash.json](Bakehouse%20Sales.lvdash.json) | Import the finished two-page dashboard into your workspace, then select your warehouse and publish it. |
| [assets/bakehouse_sales_agent.json](assets/bakehouse_sales_agent.json) | Recreate the Genie Agent, including its data sources, instructions, examples and benchmarks. Follow section 4 of notebook **03** for CLI or UI instructions. |
| [assets/bakehouse_sales.dashboard.json](assets/bakehouse_sales.dashboard.json) | Dashboard definition referenced by notebook **02**, including its CLI import example. |
| [images/](images/) | The lesson flow, Genie family, data model and curation diagrams used in the notebooks. |

When importing the full lesson, keep the `images/` and `assets/` folders alongside the notebooks. The notebooks also contain links to the presenter's live dashboard and agent; those require access to the workshop workspace. In your own workspace, create or import your own copies using the files above.

## Additional practice

Open [04 — Wrap-up and homework](04_Wrap_Up_and_Homework.sql). Add **Units per Purchase** to the metric view, create your own Genie Agent and benchmark, then compare a Genie One answer with and without the curated agent.

## Presenter materials and solutions

- [00 — Presenter walkthrough](00_Genie_Lesson_Walkthrough.sql): the timed lesson flow, navigation links and presenter checklist.
- [Homework solution](Instructor/homework_SOLUTION.sql): suggested answers and SQL. Try the exercise first; run the solution in your own workspace as directed in the notebook.

The next session covers **Lakeflow and Declarative Pipelines** on **15 December 2026**.
