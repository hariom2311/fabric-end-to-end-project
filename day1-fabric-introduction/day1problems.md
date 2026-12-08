# Day 1 — Practice Problems

**Topics covered:** Microsoft Fabric overview, OneLake, Lakehouse, trial activation, pricing, architecture

---

## Problem 1 — Trial Account Check

Identify whether each of the following Microsoft accounts can activate a Fabric trial. Explain why or why not:

| Account | Can activate Fabric trial? | Reason |
|---|---|---|
| `john@outlook.com` | | |
| `john@microsoft.com` | | |
| `john@university.edu` (Azure AD tenant) | | |
| `john@gmail.com` | | |
| `john@company.onmicrosoft.com` | | |

---

## Problem 2 — Architecture Identification

Look at the following Azure data platform description and identify which Fabric workload/item replaces each component:

> "Our current stack uses **Azure Data Factory** to copy data from SQL Server into **ADLS Gen2**. We then run **Synapse Spark notebooks** to clean the data. The clean data goes into a **Synapse Dedicated SQL Pool** for analysts. Reports are built in **Power BI** connecting to the SQL Pool via DirectQuery."

Fill in the mapping:

| Old Component | Fabric Equivalent |
|---|---|
| Azure Data Factory copy activity | |
| ADLS Gen2 storage | |
| Synapse Spark notebook | |
| Synapse Dedicated SQL Pool | |
| Power BI DirectQuery connection to SQL Pool | |

---

## Problem 3 — Pricing Calculation

Your team plans to use Fabric for a new data project. Based on the pricing from the notes, calculate:

**Scenario A: Dev / Learning environment**
- SKU: F2
- Usage: 3 hours per day, 5 days a week, 4 weeks a month
- Question: What is the estimated monthly cost for compute?

**Scenario B: Small production environment**
- SKU: F8
- Usage: Running 24×7 all month
- Question: What is the estimated monthly cost for compute?

**Scenario C: Storage cost**
- You store 500 GB in OneLake
- Question: What is the monthly storage cost?

---

## Problem 4 — OneLake Hierarchy

Draw (in text/ASCII) the OneLake hierarchy for the following scenario:

> An organization has two teams: "Marketing" and "Finance".
> Marketing has one Lakehouse called `marketing_bronze` with two Delta tables: `campaigns` and `ad_spend`.
> Finance has one Warehouse called `finance_warehouse` and one Lakehouse called `finance_silver` with one table: `gl_entries`.

---

## Problem 5 — Lakehouse vs Warehouse Decision

For each of the following use cases, decide whether to use a **Lakehouse** or a **Warehouse** and give a reason:

1. A data engineer needs to ingest raw JSON files from an API and store them before transformation.
2. A SQL analyst needs to write a stored procedure that merges daily sales records into a fact table.
3. A data scientist needs to run PySpark ML training on 50 GB of clickstream data.
4. A BI developer needs to create Power BI reports with Direct Lake mode on cleaned, aggregated data.
5. A pipeline needs to store both raw CSV files AND the Delta table version of the same data in one place.

---

## Problem 6 — Medallion Layer Identification

For each item below, identify which Medallion layer it belongs to (Bronze, Silver, or Gold):

| Item | Medallion Layer |
|---|---|
| Raw API response stored as JSON files | |
| Customer table with nulls removed, types cast correctly | |
| Monthly sales summary aggregated by region for dashboards | |
| Original CSV export from SAP, unmodified | |
| Fact table joined with dimension tables, ready for Power BI | |
| Duplicate-removed and standardized product catalog | |

---

## Problem 7 — Direct Lake vs Import vs DirectQuery

Match each scenario to the best Power BI connection mode (Import, DirectQuery, or Direct Lake):

1. Data updates every hour; reports must always show fresh data; dataset is 500 GB.
2. Small 100 MB dataset, updated once a day; report must load in under 1 second.
3. Data is in a Fabric Lakehouse (Delta Parquet); you want fast queries without scheduled refresh.
4. Data is in an on-premises SQL Server; you cannot move data to the cloud.

---

## Bonus — Shortcut Use Case

Your company has 10 TB of historical data in an existing **Azure Data Lake Gen2** account that cannot be moved due to compliance reasons. You want to run Spark transformations on this data inside Fabric Lakehouse.

Describe in 2–3 sentences how you would solve this using **Shortcuts**, without copying any data.
