# Day 2 — Interview Questions & Answers

**Topics covered:** Fabric Lakehouse, Delta Lake, PySpark, Bronze/Silver layers, SQL Endpoint, Notebooks, Spark architecture

---

## Conceptual Questions

---

**Q1. What is a Fabric Lakehouse and what are its two main sections?**

**Answer:**

A Fabric Lakehouse is a single Fabric item that combines three things in one:
1. A **file store** (`Files/` section) — for raw, unstructured, or staging files in any format (CSV, JSON, Parquet, images)
2. A **Delta Lake table store** (`Tables/` section) — for managed Delta Parquet tables queryable by both Spark and SQL
3. An **auto-provisioned SQL Endpoint** — a read-only T-SQL interface over all Delta tables in the Lakehouse

```
Lakehouse
  ├── Files/    ← any file format, unmanaged, no SQL access
  └── Tables/   ← Delta Parquet only, managed, SQL + Spark readable
```

The key design rule: raw data lands in `Files/`, processed data lives in `Tables/`. Power BI Direct Lake and the SQL Endpoint only work against `Tables/`.

---

**Q2. What is Delta Lake and why does Fabric use it as its default table format?**

**Answer:**

Delta Lake is an **open-source storage layer** that adds a transaction log (`_delta_log`) on top of Parquet files. Fabric uses Delta as the exclusive table format for Lakehouse tables because it provides:

| Feature | What it means |
|---|---|
| **ACID transactions** | Readers never see partial writes; all-or-nothing commits |
| **Time travel** | Query data at any historical version or timestamp |
| **Schema enforcement** | Prevents bad-schema writes from corrupting the table |
| **Schema evolution** | Add new columns without rewriting historical data |
| **MERGE (upsert)** | Match-and-update or insert in one operation — essential for CDC |
| **OPTIMIZE / VACUUM** | Compact small files, remove stale files for performance |

Without Delta, Parquet alone is just files — no ACID, no time travel, no upsert. Delta is what makes the Lakehouse a production-grade data store rather than a file dump.

---

**Q3. What is the difference between `overwrite`, `append`, and `merge` write modes in PySpark Delta? When do you use each?**

**Answer:**

| Mode | Behavior | Use when |
|---|---|---|
| `overwrite` | Replace the entire table with the new DataFrame | Full daily snapshot from source — source always provides all records |
| `append` | Add new rows to the existing table, never modify old rows | Incremental load — new events/records only, history is immutable |
| `merge` (MERGE) | Match on key → update if exists, insert if new | CDC / upsert — source sends both new and updated records |

**Common mistake:** Using `overwrite` for incremental data loses history. Using `append` for full snapshots creates duplicates. The write mode must match the source system's delivery pattern, not just what "feels right."

```python
# Full snapshot → overwrite
df.write.format("delta").mode("overwrite").saveAsTable("products")

# Incremental events → append
df.write.format("delta").mode("append").saveAsTable("events")

# CDC with updates → merge
target.alias("tgt").merge(source.alias("src"), "tgt.id = src.id") \
  .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
```

---

**Q4. Explain Delta Lake time travel. What problem does it solve and how do you use it?**

**Answer:**

Delta Lake time travel lets you **query a table as it existed at any previous version or timestamp**. Each commit to a Delta table creates a new version entry in `_delta_log`. You can reference any past version by number or by timestamp.

**Problem it solves:**
- A pipeline bug overwrites the table with bad data → restore by reading the last good version
- Audit requirement: "what did the customer table look like on Jan 1?" → query that exact snapshot
- Reproducible ML: pin your training dataset to a specific version so retraining produces the same model

```python
# By version
df = spark.read.format("delta").option("versionAsOf", 5).load("Tables/orders")

# By timestamp
df = spark.read.format("delta").option("timestampAsOf", "2024-01-15").load("Tables/orders")

# SQL syntax
spark.sql("SELECT * FROM orders VERSION AS OF 5")
spark.sql("SELECT * FROM orders TIMESTAMP AS OF '2024-01-15'")
```

**Retention limit:** Time travel only works within the VACUUM retention window (default 7 days). After `VACUUM`, older versions are deleted permanently.

---

**Q5. What is the purpose of the Bronze layer? Why should Bronze data never be transformed aggressively?**

**Answer:**

The Bronze layer is the **raw landing zone** — data stored as close to the source as possible, with minimal to no transformation.

**Why keep Bronze raw:**

```
Scenario: Your Silver transform had a bug that dropped a column.
You discover it 3 days later.

Without Bronze:
  You need to re-pull the data from the source system.
  Source may not retain old data. Pipeline may not be re-triggerable.
  Result: data loss.

With Bronze:
  Reprocess from Bronze → all original source data is there.
  No source re-pull needed.
  Result: clean recovery.
```

**Bronze rules:**
- Keep all source columns (even ones you don't need now — future requirements will)
- Use `inferSchema="false"` — cast everything to string; source data may be inconsistent
- Append-only — never overwrite; each load run adds new rows with a `_load_timestamp` metadata column
- Add `_source_file` metadata — always know which file a row came from

Bronze is an insurance policy. Its cost is storage. Its value is recoverability.

---

**Q6. What is the difference between the Lakehouse SQL Endpoint and a Fabric Warehouse?**

**Answer:**

Both allow T-SQL queries against Delta Parquet data in OneLake — the difference is capability:

| | Lakehouse SQL Endpoint | Fabric Warehouse |
|---|---|---|
| DML | SELECT only (read-only) | Full: INSERT, UPDATE, DELETE, MERGE |
| DDL | None — tables managed by Spark | Full: CREATE TABLE, stored procs, views, functions |
| Data source | Spark-created Delta tables | Tables created via T-SQL or Spark |
| Auto-provision | Yes — comes free with every Lakehouse | No — you create it as a separate item |
| Typical user | SQL analyst querying Spark-managed data | SQL engineer building DWH logic |

**Key insight:** Both read the **same underlying Delta files in OneLake** — there is no data duplication. The SQL Endpoint is read-only access to Spark-managed tables. The Warehouse is a full T-SQL environment that also happens to store data as Delta under the hood.

**Medallion mapping:**
- Bronze and Silver tables → Spark (Notebook) writes → SQL Endpoint for analyst reads
- Gold layer aggregates → Warehouse for complex T-SQL logic → Power BI on top

---

**Q7. How does cross-Lakehouse table access work in Fabric?**

**Answer:**

Within the same Fabric workspace, you can read from any Lakehouse by using its **three-part name** in Spark or SQL:

```python
# PySpark
df = spark.table("bronze_lh.bronze_orders")
df = spark.table("silver_lh.silver_orders")

# Spark SQL
spark.sql("SELECT * FROM bronze_lh.bronze_orders")
```

**How it works internally:** Fabric registers each Lakehouse's tables in a workspace-level Hive metastore. When you reference `bronze_lh.bronze_orders`, Spark resolves it to the correct OneLake path without data movement. It's a pointer, not a copy.

**Limitation:** Cross-workspace reads require either a **Shortcut** (creates a pointer from one Lakehouse to another workspace's data) or the full OneLake ABFSS path:
```python
df = spark.read.format("delta").load(
    "abfss://workspace-id@onelake.dfs.fabric.microsoft.com/bronze_lh.Lakehouse/Tables/bronze_orders"
)
```

---

## Scenario Questions

---

**Q8. A data engineer ran a pipeline that appended 500,000 duplicate rows to the Silver orders table. How do you recover?**

**Answer:**

Step 1 — Identify the bad version using Delta history:
```python
from delta.tables import DeltaTable

dt = DeltaTable.forName(spark, "silver_lh.silver_orders")
dt.history().select("version", "timestamp", "operation", "operationParameters").show(20, False)
```

Step 2 — Read the last known good version (e.g., version 10 before the bad append):
```python
good_df = spark.read.format("delta") \
    .option("versionAsOf", 10) \
    .load("Tables/silver_orders")
```

Step 3 — Overwrite the table with the good version:
```python
good_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_lh.silver_orders")
```

Step 4 — Run VACUUM after recovery (once you no longer need older versions):
```python
spark.sql("VACUUM silver_lh.silver_orders RETAIN 168 HOURS")
```

**Key point:** This recovery is only possible because Delta kept the full history. With plain Parquet or overwrite mode, the data would have been unrecoverable.

---

**Q9. A new column `discount_pct` was added to the source orders system starting from today. Your Bronze ingestion pipeline uses `mode("append")`. How do you handle this schema change without breaking the existing Bronze table?**

**Answer:**

Use **`mergeSchema=true`** on the write operation. This tells Delta to automatically extend the table schema when new columns appear in the incoming DataFrame:

```python
new_df.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \  # ← this is the key
    .saveAsTable("bronze_lh.bronze_orders")
```

**What happens:**
- Existing rows get `null` for the new `discount_pct` column (they predate the column)
- New rows include the `discount_pct` value
- No data loss, no pipeline failure

**Without `mergeSchema`:** Spark throws `AnalysisException: cannot evolve schema implicitly` and the pipeline fails.

**Best practice for Bronze:** Always include `mergeSchema=true` on Bronze appends. Source schemas change without warning, and Bronze should absorb any schema drift rather than fail.

---

**Q10. You are designing a Silver layer transformation for orders. Your pipeline runs daily. If the pipeline is re-run on the same day due to a failure, it must not create duplicate rows. What approach do you use?**

**Answer:**

Use a **MERGE (upsert)** write pattern keyed on `order_id`. MERGE is **idempotent** — running it twice with the same source data produces the same result:

```python
from delta.tables import DeltaTable

target = DeltaTable.forName(spark, "silver_lh.silver_orders")

target.alias("tgt").merge(
    silver_df.alias("src"),
    "tgt.order_id = src.order_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()
```

**Why MERGE is safe to re-run:**
- First run: order 1001 not in target → INSERT
- Re-run on failure: order 1001 already in target → UPDATE (same values → no net change)
- Result is identical whether run once or twice

**Avoid these patterns for Silver:**
- `mode("append")` on re-run → creates duplicates
- `mode("overwrite")` → destroys history if the Silver table is append-based

**Idempotency** is a first-class requirement for production pipelines. Design every transformation layer to be safely re-runnable.

---

**Q11. Your Spark notebook is taking 45 minutes to process 10 GB of orders data. A colleague says the job has 10,000 small files. What is causing the slowness and how do you fix it?**

**Answer:**

This is the **small file problem** — a very common performance issue in Delta/Spark pipelines.

**Root cause:** Spark creates one task per input file. With 10,000 tiny files:
- 10,000 task launches (overhead per task: ~100ms each = ~17 minutes of overhead alone)
- Each task reads a tiny file — far below the optimal 128MB–256MB per task
- Far more I/O round trips to OneLake than necessary

**Fix: Run `OPTIMIZE`** to compact the small files into larger ones:

```python
# Option 1: Pure compaction
spark.sql("OPTIMIZE silver_lh.orders")

# Option 2: Compaction + Z-ORDER (also co-locate data by order_date for filter queries)
spark.sql("OPTIMIZE silver_lh.orders ZORDER BY (order_date)")
```

**What OPTIMIZE does:**
- Rewrites many small Parquet files into a few large ones (~1 GB each by default)
- Updates `_delta_log` to point to the new files
- Old small files are still on disk until VACUUM runs

**After OPTIMIZE:** a query that previously hit 10,000 files now hits 10–15 large files. Task count drops dramatically, job time drops from 45 min to potentially 5 min.

**Prevention:** Schedule `OPTIMIZE` after bulk insert pipeline runs, especially for append-heavy Bronze tables.
