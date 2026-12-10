# Day 3 — Practice Problems

---

## Problem 1 — Dataflow Gen2 vs Notebook Decision

A business analyst on your team wants to pull data from a SharePoint List (employee leave records) and load it into the Silver Lakehouse as a Delta table every morning. She knows Excel and Power Query but has never written Python.

**Questions:**
1. Which Fabric tool should she use and why?
2. What output mode (Replace or Append) should she pick, and what does each do to the Delta table on every refresh?
3. What would you use instead if the requirement changes to: "keep a full history of every version of a leave record (SCD Type 2)"?

---

## Problem 2 — Pipeline Activity Chain

You are building a daily pipeline for Bronze ingestion. The steps are:

1. Copy raw orders CSV from Azure Blob into `bronze_lh/Files/raw/orders/`
2. Only if at least 1 row was copied — run the Bronze notebook
3. If the notebook fails — send an alert via a REST API webhook
4. Always — write the run result (success/fail + row count) to a log table

**Questions:**
1. List the activities you would add to the Pipeline and in what order.
2. Write the If Condition expression to check whether rows were copied (the Copy Activity is named `Copy_orders`).
3. How do you pass today's date to the Bronze notebook as a parameter?

---

## Problem 3 — Shortcut Decision

You have three scenarios. For each one, decide whether to use a Shortcut or a Copy Activity and explain why:

| # | Scenario |
|---|---|
| A | Source: ADLS Gen2 container. Data is updated by an external team twice a day. You want the latest data always visible in your Lakehouse without managing a sync job. |
| B | Source: on-premises SQL Server. You need to apply transformations and load into Bronze as an append-only Delta table. |
| C | Bronze Delta table in `DS-Platform Ingestion` workspace. The Silver team in `DS-Domain A Data` workspace needs to read it without duplicating storage. |

---

## Problem 4 — Dataflow Gen2 Transformation Steps

You receive a CSV with this structure:

```
CUST_ID | FULL_NAME     | EMAIL_ADDRESS          | SIGN_UP_DT | MONTHLY_SPEND
C100    | Alice Smith   | alice@example.com      | 10/01/2024 | 1200.50
C101    | Bob Jones     |                        | 11/01/2024 | 850.00
C102    | Charlie Brown | charlie@example.com    | 15/01/2024 | -50.00
```

Using Dataflow Gen2, list the Applied Steps (in order) you would add to produce a clean Silver table with:
- Columns renamed to snake_case
- `sign_up_dt` as a Date type
- `monthly_spend` as a Decimal type
- Rows with null `email_address` removed
- Rows with `monthly_spend <= 0` removed

---

## Problem 5 — Pipeline Expressions

Write the pipeline expression for each requirement:

| # | Requirement | Expression |
|---|---|---|
| A | Today's date as `yyyy-MM-dd` | ? |
| B | The value of a pipeline parameter called `source_table` | ? |
| C | Number of rows copied by an activity named `Copy_customers` | ? |
| D | Concatenate the string `"bronze_"` with the `source_table` parameter | ? |
| E | Check if the rows copied by `Copy_customers` is greater than zero | ? |

---

## Problem 6 — Shortcut in Tables/ vs Files/

Your team creates a Shortcut pointing to an external ADLS Gen2 path that contains Delta Lake files (`_delta_log/` + Parquet files). They place it in two different locations:

- **Option A:** Shortcut in `bronze_lh/Files/raw_data/`
- **Option B:** Shortcut in `bronze_lh/Tables/raw_data/`

For each option, answer:
1. Can a Spark Notebook read this data?
2. Does it appear in the SQL Endpoint?
3. Can Power BI use it as a Direct Lake source?
4. Which option is correct for sharing a Delta table across workspaces?

---

## Problem 7 — Tool Selection

Match each scenario to the best Fabric tool:

| # | Scenario | Tool |
|---|---|---|
| A | An engineer needs to run a MERGE (upsert) on a 50M row Silver table | ? |
| B | A data analyst needs to load data from Salesforce into a Lakehouse table with no code | ? |
| C | A pipeline needs to run a Bronze notebook, then a Silver notebook, then a Gold notebook in order — only if each previous step succeeds | ? |
| D | The team wants to access raw Parquet files from an S3 bucket inside their Lakehouse without copying the data | ? |
| E | A developer wants to upload a sample CSV from their laptop to the Lakehouse for testing | ? |
| F | An analyst wants to query Silver tables with T-SQL without opening a Notebook | ? |
