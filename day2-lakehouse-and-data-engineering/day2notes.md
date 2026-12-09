# Day 2 — Lakehouse & Data Engineering in Fabric

---

## Table of Contents
1. [Recap: Where We Left Off](#1-recap-where-we-left-off)
2. [The Fabric Lakehouse — Deep Dive](#2-the-fabric-lakehouse--deep-dive)
3. [Delta Lake — The Engine Under the Hood](#3-delta-lake--the-engine-under-the-hood)
4. [Spark in Fabric — Notebooks and Spark Job Definitions](#4-spark-in-fabric--notebooks-and-spark-job-definitions)
5. [Data Ingestion Patterns](#5-data-ingestion-patterns)
6. [Building the Bronze Layer](#6-building-the-bronze-layer)
7. [Building the Silver Layer](#7-building-the-silver-layer)
8. [PySpark Essentials for Fabric](#8-pyspark-essentials-for-fabric)
9. [Lakehouse SQL Endpoint](#9-lakehouse-sql-endpoint)
10. [Notebook Best Practices in Fabric](#10-notebook-best-practices-in-fabric)

---

## Practice Setup — Run This First

> **Before any code example in these notes:** open a Fabric Notebook, attach it to your Lakehouse, and run the cell below. It creates all four sample tables that every section references. You only need to run it once per session.

```python
from pyspark.sql import functions as F
from pyspark.sql.types import *

# --- orders ---
orders_data = [
    (1001, 100, "2024-01-10", 250.75, "SHIPPED",   "North"),
    (1002, 101, "2024-01-11",  89.00, "PENDING",   "South"),
    (1003, 100, "2024-01-12",  15.00, "CANCELLED", "North"),
    (1004, 102, "2024-01-13", 320.00, "SHIPPED",   "North"),
    (1005, 103, "2024-01-14", 175.50, "PENDING",   "East"),
]
orders_schema = StructType([
    StructField("order_id",    IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("order_date",  StringType(),  True),
    StructField("amount",      DoubleType(),  True),
    StructField("status",      StringType(),  True),
    StructField("region",      StringType(),  True),
])
orders_df = spark.createDataFrame(orders_data, orders_schema) \
    .withColumn("order_date", F.col("order_date").cast(DateType()))

orders_df.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("orders")

# --- customers ---
customers_data = [
    (100, "Alice",   "North", "alice@example.com"),
    (101, "Bob",     "South", "bob@example.com"),
    (102, "Charlie", "North", "charlie@example.com"),
    (103, "Diana",   "East",  "diana@example.com"),
]
customers_schema = StructType([
    StructField("customer_id", IntegerType(), True),
    StructField("name",        StringType(),  True),
    StructField("region",      StringType(),  True),
    StructField("email",       StringType(),  True),
])
customers_df = spark.createDataFrame(customers_data, customers_schema)

customers_df.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("customers")

# --- silver_orders (cleaned copy) ---
orders_df.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("silver_orders")

# --- bronze_orders (raw copy with metadata columns) ---
orders_df \
    .withColumn("_load_timestamp", F.current_timestamp()) \
    .withColumn("_source_file", F.lit("Files/raw/orders/2024-01-15.csv")) \
    .write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("bronze_orders")

print("Sample tables created: orders, customers, silver_orders, bronze_orders")
```

---

## 1. Recap: Where We Left Off

### Day 1 Summary (What We Know)

```
Microsoft Fabric
  └── One platform: Data Engineering + Factory + Warehouse + Real-Time + BI
  └── OneLake: single Delta Parquet storage for all workloads
  └── Medallion: Bronze → Silver → Gold pattern
  └── Lakehouse: primary item for data engineers
  └── Trial: F64, 60 days, work/school account required
```

### Day 2 Goal: Go Hands-On with Lakehouse + Spark

Today we build the actual Bronze and Silver layers using:
- **Lakehouse** as our storage item
- **Notebooks** (PySpark) as our transformation engine
- **Delta Lake** operations: read, write, merge, time travel

By the end of today you will have ingested raw data into a Bronze Lakehouse and transformed it into a clean Silver Lakehouse — the first two layers of the full pipeline we build in this course.

---

## 2. The Fabric Lakehouse — Deep Dive

### What Exactly Is a Lakehouse?

A **Lakehouse** in Fabric is a single item that combines:
- A **file store** (like ADLS Gen2 — raw CSV, JSON, Parquet, images, etc.)
- A **Delta Lake table store** (managed Delta tables queryable by Spark or SQL)
- An **auto-provisioned SQL Endpoint** (read-only T-SQL access to Delta tables)

```
Lakehouse: bronze_lh
  ├── Tables/            ← Managed Delta Lake tables (Spark + SQL readable)
  │     ├── orders/
  │     │     ├── _delta_log/
  │     │     ├── part-00001.parquet
  │     │     └── part-00002.parquet
  │     └── customers/
  │           ├── _delta_log/
  │           └── part-00001.parquet
  └── Files/             ← Unmanaged files (staging area, raw ingestion)
        ├── raw/
        │     ├── orders_2024-01-01.csv
        │     └── orders_2024-01-02.csv
        └── archive/
              └── orders_2023.csv
```

### Lakehouse vs ADLS Gen2

| Feature | Fabric Lakehouse | Azure Data Lake Gen2 |
|---|---|---|
| Provisioning | Auto-created with Lakehouse item | Manually create storage account |
| Delta table support | Built-in (Tables/ folder) | Manual (you manage Delta files) |
| SQL access | Auto SQL Endpoint | None by default |
| Spark access | From any Fabric notebook | Via mount or abfss:// path |
| Shortcut target | Yes — can shortcut FROM external ADLS | N/A (it is the external store) |
| Access path | `Files/` and `Tables/` in notebook | `abfss://container@account.dfs.core.windows.net/` |

### Managed Tables vs Unmanaged Files

| | Tables/ folder | Files/ folder |
|---|---|---|
| Format | Delta Parquet (enforced) | Any file (CSV, JSON, Parquet, images) |
| SQL Endpoint | Yes — auto-visible | No |
| Spark read | `spark.read.format("delta").load("Tables/orders")` | `spark.read.csv("Files/raw/orders.csv")` |
| Power BI Direct Lake | Yes | No |
| Use case | Processed data | Raw / staging data |

> **Rule:** Raw files from source systems go into `Files/`. Once transformed, write as Delta tables into `Tables/`. Power BI should always read from `Tables/`.

### How to Create a Lakehouse

1. Open your workspace → click **New** → **Lakehouse**
2. Name it (e.g., `bronze_lh`, `silver_lh`)
3. Click **Create**
4. You immediately see the Lakehouse explorer with `Tables/` and `Files/`

**Naming convention for this course:**

```
bronze_lh   ← raw ingestion Lakehouse
silver_lh   ← cleaned / typed Lakehouse
gold_lh     ← aggregated / serve Lakehouse (or use a Warehouse for Gold)
```

---

## 3. Delta Lake — The Engine Under the Hood

### Why Delta Lake?

Delta Lake is an **open-source storage layer** that sits on top of Parquet files and adds:

```
Plain Parquet files:
  part-00001.parquet
  part-00002.parquet
  part-00003.parquet  ← just files, no metadata

Delta Lake (Parquet + transaction log):
  _delta_log/
    00000000000000000000.json   ← commit 0: schema + first file list
    00000000000000000001.json   ← commit 1: appended 2 new files
    00000000000000000002.json   ← commit 2: deleted old files, added compacted file
  part-00001.parquet
  part-00002.parquet
  part-00010.parquet  ← compacted file from OPTIMIZE
```

The `_delta_log` is what gives Delta its superpowers.

### Four Key Delta Features You Will Use Daily

#### 3.1 ACID Transactions

```
Problem without ACID:
  Writer is in the middle of writing 10 new Parquet files.
  Reader runs a query — reads 4 new files + 6 old files = corrupt result.

Delta ACID:
  Writer commits all 10 files atomically to _delta_log.
  Reader only sees committed versions — never a partial write.
```

#### 3.2 Time Travel

Query data as it existed at a previous point in time.

```python
# Read the table as it was 3 versions ago
df_old = spark.read.format("delta") \
    .option("versionAsOf", 3) \
    .load("Tables/orders")

# Read as of a timestamp
df_yesterday = spark.read.format("delta") \
    .option("timestampAsOf", "2024-01-15") \
    .load("Tables/orders")
```

```sql
-- SQL time travel (in Fabric SQL Endpoint or Spark SQL)
SELECT * FROM orders VERSION AS OF 3;
SELECT * FROM orders TIMESTAMP AS OF '2024-01-15';
```

**Use cases:**
- Audit: what did the data look like before the bad pipeline run?
- Recovery: restore after accidental DELETE
- Reproducible ML: train on the same snapshot every time

#### 3.3 Schema Enforcement and Evolution

```python
# Schema enforcement (default ON) — prevents bad writes
df_bad = spark.createDataFrame([(1, "wrong_col")], ["id", "wrong_column"])
df_bad.write.format("delta").mode("append").save("Tables/orders")
# AnalysisException: cannot evolve schema implicitly

# Schema evolution (opt-in) — allows adding new columns
df_new = spark.createDataFrame([(1, "Alice", "New York")], ["id", "name", "city"])
df_new.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .save("Tables/orders")
# New 'city' column added automatically
```

#### 3.4 MERGE (Upsert / SCD Type 1)

The most important Delta operation for data pipelines:

```python
from delta.tables import DeltaTable

target = DeltaTable.forPath(spark, "Tables/customers")

source_df = spark.read.format("delta").load("Tables/customers_staging")

target.alias("tgt").merge(
    source_df.alias("src"),
    "tgt.customer_id = src.customer_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()
```

```
MERGE logic:
  Source has customer_id = 101, name = "Alice Updated"
  Target has customer_id = 101, name = "Alice"
  → MATCH found → UPDATE target row

  Source has customer_id = 999 (new)
  Target does not have customer_id = 999
  → NO MATCH → INSERT new row
```

### Delta Log Deep Dive

```
_delta_log/00000000000000000001.json (example commit):

{
  "commitInfo": {
    "timestamp": 1704067200000,
    "operation": "WRITE",
    "operationParameters": {"mode": "Append"},
    "readVersion": 0,
    "isBlindAppend": true
  },
  "add": {
    "path": "part-00002.parquet",
    "size": 12345,
    "stats": "{\"numRecords\":1000,\"minValues\":{\"order_id\":1},\"maxValues\":{\"order_id\":1000}}"
  }
}
```

This is how Delta knows which files are "live" vs "deleted" without actually removing them from storage immediately.

### Delta Maintenance Commands

```python
# OPTIMIZE — compact small files into larger ones (improves query speed)
spark.sql("OPTIMIZE bronze_lh.orders")

# Z-ORDER — sort data by a column while compacting (improves column-filter queries)
spark.sql("OPTIMIZE bronze_lh.orders ZORDER BY (order_date)")

# VACUUM — delete old Parquet files no longer referenced by _delta_log
# Default retention: 7 days (do NOT go below 7 days if time travel is needed)
spark.sql("VACUUM bronze_lh.orders RETAIN 168 HOURS")
```

---

## 4. Spark in Fabric — Notebooks and Spark Job Definitions

### How Spark Works in Fabric

Fabric runs **Apache Spark 3.4** on the **Trident runtime**. When you open a Notebook and run a cell, Fabric:
1. Allocates a Spark cluster from the workspace's Capacity (CUs)
2. Starts the Spark driver + executors
3. Runs your code
4. The cluster stays alive for a configurable idle timeout (default: 20 minutes)

```
Your Notebook
     |
     ▼
Spark Driver (runs on Fabric capacity)
     |
     ├── Executor 1 (processes partitions 1–10)
     ├── Executor 2 (processes partitions 11–20)
     └── Executor 3 (processes partitions 21–30)
                        |
                        ▼
                  OneLake (Delta Parquet files)
```

**Key point:** The cluster is shared with other workloads in your workspace. A large Spark job will consume more CUs and may throttle other workloads if the capacity is small (F2/F4).

### Notebooks in Fabric

A Fabric Notebook is a **Jupyter-compatible notebook** that runs PySpark, Spark SQL, Scala, or R.

#### Built-in Variables (No Setup Needed)

```python
# These are pre-wired in every Fabric notebook — do NOT import or define them

spark        # SparkSession — use to run Spark operations
mssparkutils  # Fabric utility library (file operations, secrets, notebooks)
notebookutils # alias for mssparkutils in some contexts
```

#### Attaching a Notebook to a Lakehouse

A Notebook must be **attached to a Lakehouse** to use shorthand table paths:

```
Notebook settings → Add Lakehouse → select bronze_lh → Set as default
```

Once attached:
```python
# Without attachment: full path needed
df = spark.read.format("delta").load("abfss://workspace@onelake.dfs.fabric.microsoft.com/bronze_lh.Lakehouse/Tables/orders")

# With attachment: shorthand works
df = spark.read.format("delta").load("Tables/orders")

# Or via spark.table() (even shorter):
df = spark.table("orders")  # reads from the attached Lakehouse
```

#### Running Shell and File Commands with mssparkutils

```python
# List files in the Lakehouse Files section
mssparkutils.fs.ls("Files/raw")

# Copy a file within OneLake
mssparkutils.fs.cp("Files/raw/orders.csv", "Files/archive/orders.csv")

# Check if a path exists
mssparkutils.fs.exists("Files/raw/orders.csv")

# Read a secret from Azure Key Vault (linked to Fabric)
password = mssparkutils.credentials.getSecret("my-keyvault", "db-password")
```

### Spark Job Definitions

A **Spark Job Definition** is a way to run a `.py` script (not a notebook) as a scheduled Spark job.

```
Notebook              vs          Spark Job Definition
  Interactive (cell-by-cell)        Non-interactive (runs top to bottom)
  Good for exploration              Good for production pipelines
  Can't be called from Pipeline     Can be called from Data Pipeline
  Parameters via widgets            Parameters via args / config file
```

**When to use Spark Job Definitions:**
- Production-grade daily ingestion scripts
- Need to call the job from a Data Pipeline on a schedule
- Job is too long / complex for a notebook

---

## 5. Data Ingestion Patterns

### Three Ways to Get Data Into a Lakehouse

```
Source Systems
      |
      ├── 1. Upload manually → Files/ section (learning / one-time)
      ├── 2. Data Pipeline (Copy Activity) → Files/ or Tables/ (production)
      └── 3. Notebook (Spark read + write) → Tables/ (transformation pipelines)
```

### Pattern 1: Manual Upload (Learning / One-Time)

Good for class exercises and exploring a new dataset:

1. Open Lakehouse → **Files/** section
2. Click **Upload** → **Upload files** (or drag and drop)
3. Select your CSV / JSON / Parquet file
4. File appears under `Files/raw/` (or wherever you dropped it)

To convert uploaded file to a Delta table:
```
Right-click the file → "Load to Delta table"
→ Fabric creates a Delta table in Tables/ from your CSV
```

### Pattern 2: Data Pipeline Copy Activity (Production Ingestion)

A **Data Pipeline** in Fabric uses the Azure Data Factory engine to copy data from 100+ sources:

```
Source (SQL Server, REST API, Blob, S3, SAP...)
           |
    Copy Activity
           |
    Destination: Lakehouse Files/ or Tables/
```

```
Pipeline configuration (Copy Activity):
  Source:
    - Type: SQL Server
    - Server: prod-sql.company.com
    - Database: SalesDB
    - Table: dbo.orders

  Destination:
    - Type: Lakehouse
    - Workspace: fabric-learning
    - Lakehouse: bronze_lh
    - Root folder: Files
    - File path: raw/orders/YYYY/MM/DD/   ← partitioned by date
    - File format: Parquet
```

### Pattern 3: Notebook Spark Read + Write (Transformation)

The core pattern for Bronze → Silver transformations:

```python
# Step 1: Read raw file from Files/ section
raw_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("Files/raw/orders.csv")

# Step 2: Transform (clean, cast, rename)
clean_df = raw_df \
    .withColumn("order_date", raw_df["order_date"].cast("date")) \
    .withColumn("amount", raw_df["amount"].cast("double")) \
    .dropDuplicates(["order_id"]) \
    .filter(raw_df["order_id"].isNotNull())

# Step 3: Write as Delta table into Tables/ section
clean_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("orders_clean")  # saves to attached Lakehouse Tables/orders_clean
```

### Write Modes

| Mode | Behavior | When to use |
|---|---|---|
| `overwrite` | Replace entire table | Full load — reload all data from source |
| `append` | Add rows to existing table | Incremental load — add new rows only |
| `error` (default) | Fail if table exists | First-time creation only |
| `ignore` | Skip if table exists | Idempotent first-write scripts |
| MERGE | Match + upsert rows | CDC / SCD patterns |

---

## 6. Building the Bronze Layer

### What Bronze Is

```
Bronze = raw data, as close to source as possible
  ✓ Minimal transformations
  ✓ Full history (append-only or snapshot)
  ✓ All source columns preserved (even ones you don't need yet)
  ✗ No business logic
  ✗ No joins with other tables
  ✗ No null handling
```

**Why keep raw data?** If a downstream transformation has a bug, you can reprocess from Bronze without re-hitting the source system.

### Bronze Ingestion Notebook Pattern

```python
# bronze_ingestion.ipynb

from pyspark.sql import functions as F
from pyspark.sql.types import *
import datetime

# --- Config ---
source_file = "Files/raw/orders/2024/01/orders_2024-01-15.csv"
target_table = "bronze_orders"
load_timestamp = F.current_timestamp()

# --- Read raw ---
raw_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false")  \  # intentionally keep everything as string in Bronze
    .csv(source_file)

# --- Add metadata columns ---
bronze_df = raw_df \
    .withColumn("_load_timestamp", load_timestamp) \
    .withColumn("_source_file", F.lit(source_file))

# --- Write to Bronze Lakehouse ---
bronze_df.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable(target_table)

print(f"Loaded {bronze_df.count()} rows into {target_table}")
```

**Key decisions for Bronze:**
- `inferSchema="false"` — keep all columns as strings; source data is unreliable
- `mode("append")` — never overwrite Bronze; keep full history
- `_load_timestamp` and `_source_file` metadata columns — always know when and from where data came

### Bronze Folder Structure in Lakehouse

```
bronze_lh
  ├── Tables/
  │     ├── bronze_orders/        ← Delta table, appended daily
  │     ├── bronze_customers/
  │     └── bronze_products/
  └── Files/
        └── raw/
              ├── orders/
              │     └── 2024/01/15/orders_2024-01-15.csv
              └── customers/
                    └── customers_snapshot_2024-01-15.csv
```

---

## 7. Building the Silver Layer

### What Silver Is

```
Silver = cleaned, typed, deduplicated, standardized data
  ✓ Correct data types (string → date, string → double)
  ✓ Null handling (drop, fill, flag)
  ✓ Deduplication
  ✓ Column renaming to snake_case standard
  ✓ Basic business rule enforcement (e.g., amount must be > 0)
  ✗ No aggregations
  ✗ No joins between business entities (that's Gold)
```

### Bronze → Silver Transformation Notebook

```python
# silver_orders_transform.ipynb

from pyspark.sql import functions as F
from pyspark.sql.types import *

# --- Read from Bronze ---
bronze_df = spark.table("bronze_lh.bronze_orders")  # cross-lakehouse read

# --- Type casting ---
silver_df = bronze_df \
    .withColumn("order_id",    F.col("order_id").cast(IntegerType())) \
    .withColumn("customer_id", F.col("customer_id").cast(IntegerType())) \
    .withColumn("order_date",  F.col("order_date").cast(DateType())) \
    .withColumn("amount",      F.col("amount").cast(DoubleType())) \
    .withColumn("status",      F.upper(F.trim(F.col("status"))))  # normalize string

# --- Null handling ---
silver_df = silver_df \
    .filter(F.col("order_id").isNotNull()) \
    .filter(F.col("customer_id").isNotNull()) \
    .filter(F.col("amount") > 0) \
    .fillna({"status": "UNKNOWN"})

# --- Deduplication (keep latest by load_timestamp) ---
from pyspark.sql.window import Window

window_spec = Window.partitionBy("order_id").orderBy(F.col("_load_timestamp").desc())
silver_df = silver_df \
    .withColumn("_rank", F.row_number().over(window_spec)) \
    .filter(F.col("_rank") == 1) \
    .drop("_rank")

# --- Rename columns to snake_case standard ---
silver_df = silver_df \
    .withColumnRenamed("order_id", "order_id") \
    .withColumnRenamed("CUSTOMER_ID", "customer_id") \  # normalize from UPPER source
    .drop("_source_file", "_load_timestamp")  # drop Bronze metadata columns in Silver

# --- Write to Silver Lakehouse (MERGE for idempotent reprocessing) ---
from delta.tables import DeltaTable

if spark.catalog.tableExists("silver_lh.silver_orders"):
    target = DeltaTable.forName(spark, "silver_lh.silver_orders")
    target.alias("tgt").merge(
        silver_df.alias("src"),
        "tgt.order_id = src.order_id"
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()
else:
    silver_df.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable("silver_lh.silver_orders")

print(f"Silver orders updated. Row count: {spark.table('silver_lh.silver_orders').count()}")
```

### Cross-Lakehouse Table Access

You can read from any Lakehouse in the same workspace directly by using the three-part name:

```python
# Three-part name: lakehouse_name.schema.table
# In Fabric, the schema is always "dbo" or omitted for Lakehouse tables

df = spark.table("bronze_lh.bronze_orders")   # read from bronze_lh
df = spark.table("silver_lh.silver_orders")   # read from silver_lh

# Or via SQL:
spark.sql("SELECT * FROM bronze_lh.bronze_orders LIMIT 10")
```

> To read from a Lakehouse in a **different workspace**, you need a Shortcut or use the full OneLake ABFSS path.

---

## 8. PySpark Essentials for Fabric

### Reading Data

```python
# Read CSV
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("Files/raw/orders.csv")

# Read JSON
df = spark.read \
    .option("multiLine", "true") \
    .json("Files/raw/events.json")

# Read Parquet
df = spark.read.parquet("Files/raw/data.parquet")

# Read Delta table (by path)
df = spark.read.format("delta").load("Tables/orders")

# Read Delta table (by name — requires Lakehouse attachment)
df = spark.table("orders")
```

### Writing Data

```python
# Write as Delta (overwrite)
df.write.format("delta").mode("overwrite").saveAsTable("orders_clean")

# Write as Delta (append)
df.write.format("delta").mode("append").saveAsTable("orders_clean")

# Write with partitioning (improves query performance on large tables)
df.write \
    .format("delta") \
    .mode("overwrite") \
    .partitionBy("order_date") \
    .saveAsTable("orders_partitioned")

# Write to Files section as CSV (for downstream tools that need CSV)
df.write \
    .option("header", "true") \
    .mode("overwrite") \
    .csv("Files/exports/orders_export.csv")
```

### Common Transformations

```python
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Select specific columns
df2 = df.select("order_id", "customer_id", "amount")

# Filter rows
df2 = df.filter(F.col("amount") > 100)
df2 = df.filter((F.col("status") == "SHIPPED") & (F.col("amount") > 0))

# Add / transform columns
df2 = df \
    .withColumn("amount_tax", F.col("amount") * 1.1) \
    .withColumn("order_year", F.year(F.col("order_date"))) \
    .withColumn("status_upper", F.upper(F.col("status")))

# Rename columns
df2 = df.withColumnRenamed("CUST_ID", "customer_id")

# Drop columns
df2 = df.drop("_load_timestamp", "_source_file")

# Cast column types
df2 = df \
    .withColumn("order_id", F.col("order_id").cast(IntegerType())) \
    .withColumn("order_date", F.col("order_date").cast(DateType()))

# Handle nulls
df2 = df.dropna(subset=["order_id", "customer_id"])  # drop rows with nulls in key cols
df2 = df.fillna({"status": "UNKNOWN", "amount": 0.0})  # fill nulls with defaults

# Deduplicate
df2 = df.dropDuplicates(["order_id"])  # keep one row per order_id

# Group and aggregate
df2 = df.groupBy("region", "order_date") \
        .agg(
            F.sum("amount").alias("total_sales"),
            F.count("order_id").alias("order_count"),
            F.avg("amount").alias("avg_order_value")
        )

# Sort
df2 = df.orderBy(F.col("order_date").desc(), F.col("amount").desc())

# Join
orders_df = spark.table("orders")
customers_df = spark.table("customers")
joined_df = orders_df.join(customers_df, "customer_id", "left")
```

### Useful Spark SQL in Fabric

```python
# Run SQL directly in a cell
spark.sql("""
    SELECT
        region,
        SUM(amount) AS total_sales,
        COUNT(*) AS order_count
    FROM silver_orders
    WHERE order_date >= '2024-01-01'
    GROUP BY region
    ORDER BY total_sales DESC
""").show()

# Create a temp view from a DataFrame (use in SQL cells)
df.createOrReplaceTempView("my_orders_view")
spark.sql("SELECT * FROM my_orders_view WHERE amount > 500").show()
```

### Schema Inspection

```python
# Print schema
df.printSchema()

# Show first N rows
df.show(10, truncate=False)

# Count rows
print(df.count())

# Describe statistics
df.describe("amount", "order_id").show()

# Check for nulls
from pyspark.sql.functions import col, sum as spark_sum
df.select([spark_sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()
```

---

## 9. Lakehouse SQL Endpoint

### What Is the SQL Endpoint?

Every Fabric Lakehouse automatically gets a **read-only SQL Endpoint** — a T-SQL query interface over all Delta tables in that Lakehouse's `Tables/` folder.

```
Lakehouse (bronze_lh)
  Tables/
    orders/      ← Delta table
    customers/   ← Delta table
         |
         ▼
  SQL Endpoint (auto-provisioned)
    → You can query these tables with standard T-SQL
    → Read-only: no INSERT, UPDATE, DELETE, CREATE TABLE
    → Useful for SQL analysts who don't know Spark
```

### How to Access the SQL Endpoint

1. Open your Lakehouse item
2. Top-right corner: toggle from **"Lakehouse"** to **"SQL analytics endpoint"**
3. A SQL Server Management Studio-like query editor opens
4. Write T-SQL against your Delta tables

> **Prerequisite:** The `orders` table must exist in the Lakehouse before you can query it here. Run the **Sample Data Setup** cell in Section 8 first (it calls `saveAsTable("orders")`), then switch to the SQL endpoint.

```sql
-- Works in the Lakehouse SQL Endpoint (T-SQL)
-- The 'orders' table was created by the Section 8 setup cell above
SELECT
    order_date,
    COUNT(*) AS order_count,
    SUM(amount) AS daily_revenue
FROM dbo.orders
WHERE order_date >= '2024-01-01'
GROUP BY order_date
ORDER BY order_date DESC;
```

### SQL Endpoint vs Warehouse — Comparison

| | Lakehouse SQL Endpoint | Fabric Warehouse |
|---|---|---|
| DML support | Read-only (SELECT only) | Full DML (INSERT, UPDATE, DELETE, MERGE) |
| DDL support | None — tables created by Spark only | Full DDL (CREATE TABLE, stored procs, views) |
| Performance | Good for ad-hoc queries | Better for complex, repeated DWH queries |
| Data location | Same OneLake Delta files | Same OneLake Delta files |
| Access method | Auto-provisioned with Lakehouse | Separate item you create |
| Primary user | SQL analysts querying Spark-managed data | SQL engineers building DWH objects |

> **Key insight:** Both the SQL Endpoint and the Warehouse read the **same Delta Parquet files** in OneLake. There is no data movement between them. The difference is query capability, not data storage.

---

## 10. Notebook Best Practices in Fabric

### Notebook Structure

Organize every Fabric notebook with these standard sections:

```
# Notebook: silver_orders_transform
# Lakehouse: silver_lh
# Schedule: Daily at 02:00 UTC
# Input: bronze_lh.bronze_orders
# Output: silver_lh.silver_orders

## 1. Imports and config
## 2. Read source
## 3. Transform
## 4. Quality checks
## 5. Write target
## 6. Summary / logging
```

### Parameters (Notebook Widgets)

Use **parameter cells** to make notebooks reusable across pipeline runs:

```python
# Mark this cell as "Parameters" in the cell toolbar:
# (Cell menu → Toggle parameter cell)

load_date = "2024-01-15"       # override from pipeline at runtime
source_lakehouse = "bronze_lh"
target_lakehouse = "silver_lh"
```

In a Data Pipeline, you pass values to this parameter cell:
```
Pipeline → Notebook Activity → Settings → Base parameters:
  load_date = @formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd')
```

### Logging Pattern

```python
# Simple logging with print + timestamp
# Prerequisite: run the Section 8 Sample Data Setup cell first — it creates bronze_orders and silver_orders
from datetime import datetime
from pyspark.sql import functions as F

def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")

log("Starting Bronze → Silver transform")

# In a real pipeline you would read from a separate bronze_lh:
#   df = spark.table("bronze_lh.bronze_orders")
# For practice (single Lakehouse), use the table we created in the setup cell:
df = spark.table("bronze_orders")
log(f"Read {df.count()} rows from bronze_orders")

# Apply a simple transformation
silver_df = df \
    .filter(F.col("order_id").isNotNull()) \
    .filter(F.col("amount") > 0) \
    .drop("_load_timestamp", "_source_file")

log(f"Writing {silver_df.count()} rows to silver_orders")
silver_df.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("silver_orders")
log("Done.")
```

### Data Quality Checks

Always add quality checks between Bronze → Silver and Silver → Gold:

```python
# Quality check pattern
# Prerequisite: run the Section 8 Sample Data Setup cell — it creates silver_orders
from pyspark.sql import functions as F

silver_df = spark.table("silver_orders")  # load the table we created in setup

def check(description, condition, df):
    count = df.filter(~condition).count()
    status = "PASS" if count == 0 else f"FAIL ({count} bad rows)"
    print(f"  [{status}] {description}")
    return count == 0

all_pass = True
all_pass &= check("order_id not null",   F.col("order_id").isNotNull(),   silver_df)
all_pass &= check("amount > 0",          F.col("amount") > 0,             silver_df)
all_pass &= check("order_date not null", F.col("order_date").isNotNull(), silver_df)
all_pass &= check("no duplicate orders", silver_df.count() == silver_df.dropDuplicates(["order_id"]).count(), silver_df)

if not all_pass:
    raise Exception("Quality checks failed — aborting Silver write")
```

### Performance Tips

```
1. Avoid .count() in loops — it triggers a full table scan every time.
   Cache the DataFrame if you need count + other operations on the same DF:
   df.cache()
   row_count = df.count()
   df.show()

2. Use partitionBy() on large tables (>10M rows) partitioned by date.
   Queries filtering by date will scan only relevant partitions.

3. Run OPTIMIZE + ZORDER after bulk inserts to compact small files.
   Small file problem: 1000 tiny Parquet files is slower than 10 large ones.

4. Set inferSchema="false" for Bronze ingestion — let Spark read all columns
   as strings rather than scanning the whole file to infer types.

5. Use spark.table("name") instead of spark.read.format("delta").load("Tables/name")
   — it uses the Hive metastore catalog and is slightly faster.
```

---

## Key Takeaways

1. A Fabric Lakehouse has two sections: `Files/` for raw files and `Tables/` for Delta-managed tables — always write processed data to `Tables/`
2. Delta Lake's transaction log (`_delta_log`) is what enables ACID transactions, time travel, schema evolution, and MERGE — without it, you just have plain Parquet
3. Bronze layer = raw, all columns as strings, append-only, never overwrite — it is your safety net for reprocessing
4. Silver layer = typed, cleaned, deduplicated, standardized — use MERGE for idempotent reprocessing so the pipeline can safely re-run
5. `inferSchema="false"` in Bronze ingestion is intentional — source data quality is unknown; cast types explicitly in Silver
6. The Lakehouse SQL Endpoint is auto-provisioned and read-only — it lets SQL analysts query Spark-managed Delta tables without Spark
7. Cross-lakehouse table access uses three-part names: `lakehouse_name.bronze_orders` — no data movement, just a pointer
8. Notebook parameter cells make notebooks callable from Data Pipelines with dynamic arguments (e.g., load date)
9. Data quality checks between layers are not optional — they are what separates a production pipeline from a demo
10. OPTIMIZE + VACUUM regularly on large Delta tables: compact small files for query speed, then remove unreferenced old files to control storage cost
