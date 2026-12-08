# Day 1 — Interview Questions & Answers

**Topics covered:** Microsoft Fabric overview, OneLake, Lakehouse, Warehouse, pricing, architecture, Delta Lake

---

## Conceptual Questions

---

**Q1. What is Microsoft Fabric and how is it different from Azure Synapse Analytics?**

**Answer:**

Microsoft Fabric is an all-in-one **SaaS analytics platform** that unifies data engineering, data integration, data warehousing, real-time analytics, data science, and Power BI into a single product with a **single billing model and a single storage layer (OneLake)**.

Azure Synapse Analytics is a **PaaS platform** where you provision and manage separate components (Dedicated SQL Pool, Serverless SQL Pool, Spark Pool, Synapse Pipelines) and connect them to ADLS Gen2 that you provision separately.

| Point | Fabric | Synapse |
|---|---|---|
| Storage | OneLake (auto-provisioned, one per tenant) | ADLS Gen2 (you create and manage) |
| Billing | Capacity Units (one pool for all workloads) | Per-resource: pool hours + serverless per TB |
| Power BI | Native Direct Lake integration | Separate service with connector |
| Setup | SaaS — no infra provisioning | PaaS — you manage pools, networks, scaling |
| Governance | Purview integrated | Purview optional add-on |

The key shift: in Synapse, you stitch services together. In Fabric, everything shares the same storage and security model out of the box.

---

**Q2. What is OneLake? Why is it significant?**

**Answer:**

OneLake is Fabric's **unified, tenant-wide storage layer** built on Azure Data Lake Gen2. It is:

- **One per tenant** — a single logical data lake for the entire organization, not per-workspace or per-service
- **Delta Parquet format** — all Lakehouse tables are stored as Delta files (ACID, time travel, schema evolution)
- **Shared by all workloads** — Spark, SQL Warehouse, Power BI, Real-Time Intelligence all read from and write to the same OneLake files; no data copies between services
- **ADLS Gen2 compatible** — existing tools (Azure Storage Explorer, ADF, Databricks) can access it via the OneLake endpoint

**Why it matters:** In the old fragmented Azure stack, data was copied between ADLS, Synapse SQL Pool, Databricks DBFS, and Power BI datasets — creating latency, consistency issues, and storage cost multiplication. OneLake eliminates those copies.

---

**Q3. What is a Fabric Capacity and what are CUs?**

**Answer:**

A **Fabric Capacity** is the compute resource that powers all Fabric workloads. It is purchased in **Capacity Units (CUs)** — also called F SKUs (F2, F4, F8, F16, F32, F64, etc.).

All workloads in a workspace draw from the same CU pool: Spark jobs, SQL queries, pipeline runs, Power BI refreshes — all share one engine. This is different from the old model where each service had its own compute billing.

**Key SKUs:**
- F2 (smallest, dev/learning) → ~$0.36/hr
- F64 (trial SKU) → ~$11.52/hr
- F1024 (enterprise scale) → ~$184/hr

**Smoothing:** Fabric uses a "smoothing" mechanism — burst activity can temporarily exceed CU allocation, drawing from a 24-hour rolling credit window, to handle spikes without throttling.

---

**Q4. What is the Medallion architecture and how does Fabric implement it?**

**Answer:**

The Medallion architecture (also called Bronze / Silver / Gold) is a layered data design pattern:

```
Bronze  →  raw data as-is from source (no transformations, full history)
Silver  →  cleaned, typed, deduplicated, standardized
Gold    →  business-ready aggregates, fact/dimension tables, serve layer
```

In Fabric:

| Layer | Fabric Implementation |
|---|---|
| Bronze | Lakehouse — raw files in Files/ section or Delta tables loaded via pipeline |
| Silver | Lakehouse — Spark notebooks transform Bronze Delta tables into clean Silver Delta tables |
| Gold | Lakehouse SQL Endpoint or Warehouse — T-SQL aggregations; Power BI reads via Direct Lake |

The key Fabric advantage: all three layers live in OneLake as Delta files. No data copy from Bronze to Silver storage — they are different Delta tables in the same OneLake, accessed by the same Spark engine.

---

**Q5. What is Direct Lake mode in Power BI? How is it different from Import and DirectQuery?**

**Answer:**

Direct Lake is a Power BI connection mode **exclusive to Microsoft Fabric** that reads Delta Parquet files directly from OneLake:

| Mode | How it works | Speed | Freshness | Requires |
|---|---|---|---|---|
| **Import** | Copies data into Power BI in-memory model | Fastest | Stale until next refresh | Scheduled refresh |
| **DirectQuery** | Runs live SQL query at every report interaction | Slowest (hits DB every click) | Always live | Live DB connection |
| **Direct Lake** | Reads Delta Parquet columnar files from OneLake into memory on demand | Fast as Import | Auto-syncs when Delta table changes | Fabric capacity + Lakehouse |

**Why Direct Lake is a killer feature:** It gives you Import-level query speed with DirectQuery-level freshness, without scheduled refreshes. When a Spark notebook writes a new Delta commit, Power BI picks it up automatically.

**Limitation:** Direct Lake falls back to DirectQuery if the semantic model exceeds the capacity's memory guardrails.

---

**Q6. What is the difference between a Lakehouse and a Warehouse in Fabric? When do you use each?**

**Answer:**

Both store data as Delta Parquet in OneLake. The difference is the **query engine and use case**:

| | Lakehouse | Warehouse |
|---|---|---|
| Primary engine | Apache Spark (PySpark, Spark SQL) | Full T-SQL engine |
| SQL access | Via auto-generated SQL Endpoint (read-only T-SQL) | Full read-write T-SQL |
| DML | Spark `MERGE`, `UPDATE`, `DELETE` | Native T-SQL `MERGE`, `UPDATE`, `DELETE`, stored procs |
| Unstructured files | Yes — Files/ section supports CSV, JSON, images, etc. | No |
| Schema enforcement | Flexible (schema-on-read possible) | Strict (DDL required) |
| Best for | Data engineers — raw + silver transformations | SQL analysts — gold layer, reporting, aggregations |

**Rule of thumb:**
- If your team writes **Python / PySpark** → Lakehouse
- If your team writes **T-SQL** and wants stored procedures, views, functions → Warehouse
- In practice, most orgs use **Lakehouse for Bronze/Silver** and **Warehouse for Gold**

---

**Q7. What is a Shortcut in Microsoft Fabric?**

**Answer:**

A Shortcut is a **zero-copy pointer** from a Fabric Lakehouse to data stored in an external location, without physically moving or duplicating the data.

Supported sources:
- Azure Data Lake Gen2
- Azure Blob Storage
- Amazon S3
- Google Cloud Storage
- Another OneLake path (cross-workspace)

**How it works:**
```
Fabric Lakehouse
  Tables/
    external_sales/  ← Shortcut → AWS S3 bucket (data stays in S3)
```

Spark, SQL Endpoint, and Power BI can all query through Shortcuts as if the data were in OneLake.

**When to use it:**
- Existing ADLS data you cannot or do not want to migrate
- Multi-cloud data federation
- Sharing data between workspaces without copying
- Connecting a partner's S3 data into your Fabric environment

---

**Q8. Can you use Microsoft Fabric for free? What are the limitations?**

**Answer:**

**60-day free trial:** Microsoft offers a 60-day F64 capacity trial. No credit card required — only a **work or school Microsoft 365 / Azure AD account** (personal `@outlook.com` or `@gmail.com` accounts cannot activate it). This covers all Fabric workloads including Spark, Warehouse, Pipelines, and Power BI.

**What is free forever (no trial):**
- Power BI Free (personal workspace only)
- OneLake storage (pay only for GB used, no minimum)

**What costs money after the trial:**
- Any Fabric compute — Spark jobs, SQL queries, pipeline runs, Power BI refreshes all consume CUs

**Cost control strategy:**
- Pause the Fabric capacity when not in use ($0/hr while paused, storage still billed)
- An F2 capacity used 2 hours/day costs ~$14–15/month

---

**Q9. What is Delta Lake and why does Fabric use it as the default format?**

**Answer:**

Delta Lake is an **open-source storage layer** that adds ACID transactions, versioning, and schema enforcement on top of Parquet files.

```
Delta table on disk:
  _delta_log/        ← transaction log (JSON commit files)
    00000.json
    00001.json
  part-0001.parquet
  part-0002.parquet
```

**Why Fabric chose Delta Lake:**

| Feature | Benefit |
|---|---|
| ACID transactions | No corrupt reads while a Spark job is writing |
| Time travel | Query data as of yesterday with `VERSION AS OF` / `TIMESTAMP AS OF` |
| Schema evolution | Add columns without rewriting the whole table |
| MERGE / Upsert | Handle SCD Type 1, CDC patterns cleanly |
| Open format | Databricks, Spark, Presto, Flink, and now Fabric can all read it |
| Columnar (Parquet) | Column pruning + predicate pushdown = fast analytical queries |

Delta is also the foundation for **Direct Lake mode** — Power BI reads the Parquet files directly because Delta guarantees their consistency.

---

**Q10. What is the Fabric trial capacity (F64) and what happens when it expires?**

**Answer:**

The Fabric trial provisions an **F64 capacity** — 64 Capacity Units — attached to your Microsoft 365 tenant for 60 days. F64 is a substantial compute tier (roughly equivalent to 32 Databricks DBUs/hour).

**When the trial expires:**
- The F64 capacity is **suspended** — Spark jobs, pipelines, and SQL queries stop running
- **Data is NOT deleted** — your Lakehouse tables and files remain in OneLake
- To continue, you must purchase a Fabric capacity (F2 is the smallest, ~$0.36/hr pay-as-you-go)
- Workspaces assigned to the expired trial capacity go into a "read-only" state until reassigned

**Best practice before trial expires:**
1. Export any critical notebooks and pipeline definitions
2. Purchase or switch to a paid capacity (even F2) to continue without interruption
3. Reassign your workspaces to the new capacity in Fabric Admin settings

---

## Scenario-Based Questions

---

**Q11. Your organization has 5 TB of raw data in an existing Azure Data Lake Gen2 account. The data team wants to start using Fabric without migrating this data. What do you recommend?**

**Answer:**

Use **OneLake Shortcuts**. Create a Shortcut from a Fabric Lakehouse pointing to the existing ADLS Gen2 container. The data stays physically in ADLS — no copy, no migration cost, no data movement.

```
Fabric Lakehouse (Tables/)
  raw_data/  ← Shortcut → adls://existing-account/raw/
```

Spark notebooks, SQL Endpoint, and Power BI can all query through the Shortcut as if the data were native Fabric data. When the team is ready, they can gradually write transformed Silver/Gold tables into native OneLake Delta tables while still reading Bronze data from the Shortcut.

---

**Q12. A business analyst who knows SQL wants to query Lakehouse data without writing any PySpark. Is this possible in Fabric?**

**Answer:**

Yes. Every Fabric Lakehouse automatically provisions a **SQL Endpoint** — a read-only T-SQL interface over all Delta tables in the Lakehouse.

The analyst can:
1. Open the Lakehouse → switch to **SQL Endpoint** view
2. Write standard T-SQL: `SELECT`, `JOIN`, `GROUP BY`, `WITH` (CTEs), window functions
3. Connect via SSMS or Azure Data Studio using the SQL Endpoint connection string
4. Build Power BI reports directly against the SQL Endpoint

For write operations (INSERT, UPDATE, stored procedures), they would need a **Fabric Warehouse** instead — the SQL Endpoint on a Lakehouse is read-only.

---

**Q13. What is the difference between a Dataflow Gen2 and a Data Pipeline in Fabric?**

**Answer:**

| | Dataflow Gen2 | Data Pipeline |
|---|---|---|
| Engine | Power Query / M language | Azure Data Factory engine |
| Interface | Low-code, visual query editor | Visual canvas (ADF-style) |
| Primary user | Business analysts, Power BI developers | Data engineers |
| Use case | Simple transformations and data loading with 100+ connectors | Orchestration — if/else, loops, calling notebooks, copy activities |
| Compute | Power Query online compute | Pipeline activities use Fabric capacity |
| Output | Lakehouse, Warehouse, Azure SQL | Any — determined by activity type |

**When to use which:**
- Dataflow Gen2 → an analyst needs to pull data from Salesforce, clean it, and load it to a Lakehouse without writing code
- Data Pipeline → an engineer needs to orchestrate: "run notebook A, if it succeeds copy files to Lakehouse, then trigger notebook B, send email on failure"
