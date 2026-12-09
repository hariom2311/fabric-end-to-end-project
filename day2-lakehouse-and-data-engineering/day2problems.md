# Day 2 — Practice Problems

**Topics covered:** Fabric Lakehouse, Delta Lake, PySpark transformations, Bronze/Silver layers, SQL Endpoint, Notebooks

---

## Problem 1 — Lakehouse Structure

For each item below, state whether it belongs in the `Files/` section or the `Tables/` section of a Fabric Lakehouse, and explain why:

| Item | Files/ or Tables/? | Reason |
|---|---|---|
| Raw CSV export from SAP, ingested as-is | | |
| Cleaned orders data ready for Power BI Direct Lake | | |
| JSON API response from an external weather service | | |
| Delta table of deduplicated customer records | | |
| Original PDF invoice files for compliance archiving | | |
| Bronze-level Delta table with all source columns as strings | | |

---

## Problem 2 — Delta Write Modes

For each scenario, choose the correct Spark write mode (`overwrite`, `append`, `merge`) and explain why:

1. You receive a **full daily snapshot** of the entire products catalog from the source system. There is no concept of incremental changes — the file always contains all products.

2. You receive **new order records only** (not historical) from an event stream, and you want to keep all historical orders in the table.

3. You receive a **customer change feed** (CDC) from an upstream system. It contains both new customers and updates to existing customer records. You must not create duplicate rows.

4. You are loading Bronze orders for the first time — the table does not exist yet.

---

## Problem 3 — Delta Time Travel

Your Bronze orders table was accidentally overwritten with incorrect data from a faulty pipeline run. The last correct version was **version 5** of the Delta table.

Write the PySpark code to:
1. Read the table as of version 5
2. Overwrite the current table with that historical snapshot

---

## Problem 4 — PySpark Transformation

You have a Bronze DataFrame `bronze_df` with the following schema (all columns are string type, as ingested):

| Column | Sample Value |
|---|---|
| `order_id` | "1001" |
| `customer_id` | "C-500" |
| `ORDER_DATE` | "2024-01-15" |
| `AMOUNT` | "250.75" |
| `  status  ` | "  shipped  " |
| `_load_timestamp` | "2024-01-15T02:00:00" |
| `_source_file` | "Files/raw/orders.csv" |

Write PySpark code to produce a Silver DataFrame that:
1. Casts `order_id` to Integer, `ORDER_DATE` to Date, `AMOUNT` to Double
2. Renames `ORDER_DATE` → `order_date`, `AMOUNT` → `amount`
3. Trims and upper-cases the `status` column, then renames it to `status`
4. Drops `_load_timestamp` and `_source_file`
5. Removes rows where `order_id` or `order_date` is null
6. Removes rows where `amount <= 0`

---

## Problem 5 — MERGE (Upsert)

You have a Silver table `silver_customers` and a staging DataFrame `updates_df` containing customer updates from today.

Write the PySpark Delta MERGE code that:
- If a `customer_id` exists in both → update all columns
- If a `customer_id` exists only in `updates_df` → insert the new row
- If a `customer_id` exists only in `silver_customers` → leave it unchanged (do nothing)

---

## Problem 6 — Data Quality Checks

You are writing a data quality checker for your Silver orders table. For each rule below, write the PySpark expression that would detect violations (return rows that FAIL the check):

| Rule | PySpark filter expression to find bad rows |
|---|---|
| `order_id` must not be null | |
| `amount` must be greater than 0 | |
| `status` must be one of: `SHIPPED`, `PENDING`, `CANCELLED` | |
| `order_date` must not be in the future | |
| No two rows should have the same `order_id` | |

---

## Problem 7 — SQL Endpoint vs Warehouse

A data analyst on your team needs to query the Silver Lakehouse tables. For each scenario, recommend whether they should use the **Lakehouse SQL Endpoint** or the **Fabric Warehouse**, and explain why:

1. The analyst needs to run SELECT queries and build Power BI reports — no data modifications.
2. The analyst needs to create a stored procedure that runs a weekly MERGE to maintain a slowly-changing dimension table.
3. The analyst wants to write a T-SQL view over Silver tables and share it with 10 other analysts.
4. The analyst needs a quick one-off query to verify row counts in the Bronze table after a pipeline run.

---

## Bonus — Medallion Layer Design

You are building a Fabric data platform for a retail company. The source systems are:

- **POS system**: sends a full CSV export of all transactions every night at 01:00 UTC
- **CRM system**: sends only changed customer records (CDC) via a REST API
- **Product catalog**: a static Excel file updated manually once a month

Design the Bronze and Silver layers for this platform:

1. What Fabric items (Lakehouses, Notebooks, Pipelines) would you create?
2. What ingestion pattern would you use for each source?
3. What transformations would happen at Bronze vs Silver for each source?
4. What write mode (overwrite, append, merge) would you use at each layer for each source?
