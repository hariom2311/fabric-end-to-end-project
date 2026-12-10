# Day 3 — Fabric Tools Practice Code
# Run these in a Fabric Notebook attached to your Lakehouse.
# Sections 1–3 require only the Notebook. Sections 4–6 require a Pipeline set up in the Fabric UI.

# =============================================================================
# SECTION 1: Simulating What Dataflow Gen2 Produces
# Dataflow Gen2 uses a UI — you cannot write Dataflow code in a Notebook.
# But you can replicate exactly what a Dataflow would do using PySpark,
# so you understand the transforms before clicking them in the UI.
# =============================================================================

from pyspark.sql import functions as F
from pyspark.sql.types import *

# Simulate a raw CSV that a Dataflow Gen2 would receive from SharePoint / Blob
raw_data = [
    ("C100", "Alice Smith",   "alice@example.com",   "10/01/2024", "1200.50"),
    ("C101", "Bob Jones",     None,                  "11/01/2024",  "850.00"),
    ("C102", "Charlie Brown", "charlie@example.com", "15/01/2024",  "-50.00"),
    ("C103", "Diana Prince",  "diana@example.com",   "20/01/2024",   "99.99"),
]
raw_schema = StructType([
    StructField("CUST_ID",         StringType(), True),
    StructField("FULL_NAME",       StringType(), True),
    StructField("EMAIL_ADDRESS",   StringType(), True),
    StructField("SIGN_UP_DT",      StringType(), True),
    StructField("MONTHLY_SPEND",   StringType(), True),
])
raw_df = spark.createDataFrame(raw_data, raw_schema)
raw_df.show(truncate=False)

# Replicate the Dataflow Gen2 Applied Steps in PySpark:
# Step 1: Rename columns to snake_case
# Step 2: Cast types
# Step 3: Remove rows with null email
# Step 4: Remove rows with spend <= 0

clean_df = raw_df \
    .withColumnRenamed("CUST_ID",       "customer_id") \
    .withColumnRenamed("FULL_NAME",     "full_name") \
    .withColumnRenamed("EMAIL_ADDRESS", "email_address") \
    .withColumnRenamed("SIGN_UP_DT",    "sign_up_dt") \
    .withColumnRenamed("MONTHLY_SPEND", "monthly_spend") \
    .withColumn("sign_up_dt",    F.to_date(F.col("sign_up_dt"), "dd/MM/yyyy")) \
    .withColumn("monthly_spend", F.col("monthly_spend").cast(DoubleType())) \
    .filter(F.col("email_address").isNotNull()) \
    .filter(F.col("monthly_spend") > 0)

clean_df.show(truncate=False)
clean_df.printSchema()

# Write output — this is what Dataflow Gen2 "Replace" mode does
clean_df.write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_customers_df")

print(f"Rows written: {spark.table('silver_customers_df').count()}")

# =============================================================================
# SECTION 2: Reading Data Written by a Dataflow Gen2
# After a Dataflow runs and writes to a Lakehouse table, read it back here.
# =============================================================================

# Read the table that Dataflow Gen2 would have created
df = spark.table("silver_customers_df")
df.show()
df.printSchema()

# Check Delta history (Dataflow Gen2 Replace = overwrite every refresh)
display(spark.sql("DESCRIBE HISTORY silver_customers_df"))

# =============================================================================
# SECTION 3: Shortcut Simulation — Reading an External Delta Table
# In a real setup, a Shortcut in Tables/ makes an external Delta table appear
# as a local table. Here we simulate by reading a Delta table by path.
# =============================================================================

# In production: a Shortcut in Tables/bronze_orders/ makes this work:
#   df = spark.table("bronze_orders")   ← reads from the Shortcut (no copy)

# Without a Shortcut, you read by full ABFSS path (another workspace):
# df_shortcut = spark.read.format("delta").load(
#     "abfss://<workspace-id>@onelake.dfs.fabric.microsoft.com/<lh-id>.Lakehouse/Tables/bronze_orders"
# )

# Within the same Lakehouse, three-part name works (simulates a Shortcut):
sample_data = [
    (1, "2024-01-10", 100.0, "SHIPPED"),
    (2, "2024-01-11",  50.0, "PENDING"),
]
spark.createDataFrame(sample_data, ["order_id", "order_date", "amount", "status"]) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("bronze_orders_shortcut_sim")

# Reading it as if it were a Shortcut from another Lakehouse
df_via_shortcut = spark.table("bronze_orders_shortcut_sim")
df_via_shortcut.show()
print("If this were a real Shortcut in Tables/, the data lives in another Lakehouse — no copy.")

# =============================================================================
# SECTION 4: Pipeline Expression Playground
# Expressions in Pipelines use @{...} syntax — you cannot run these in a Notebook.
# This section shows how to replicate pipeline expression logic in Python
# so you understand what each expression evaluates to before wiring it in the UI.
# =============================================================================

from datetime import datetime, timezone

# Pipeline expression equivalent: @formatDateTime(utcNow(), 'yyyy-MM-dd')
load_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
print(f"load_date (equivalent to pipeline utcNow): {load_date}")

# Pipeline expression equivalent: @concat('bronze_', pipeline().parameters.source_table)
source_table = "orders"
target_table = f"bronze_{source_table}"
print(f"target_table: {target_table}")

# Pipeline expression equivalent: @greater(activity('Copy_orders').output.rowsCopied, 0)
rows_copied = 150   # imagine this came from a Copy Activity
run_notebook = rows_copied > 0
print(f"Should run notebook: {run_notebook}")

# =============================================================================
# SECTION 5: Notebook Parameter Cell Pattern (called from Pipeline)
# In the Fabric UI: click the cell below, then Cell menu → Toggle parameter cell.
# The Pipeline Notebook Activity overrides these values at runtime.
# =============================================================================

# PARAMETER CELL — toggle this in the Fabric UI
load_date   = "2024-01-15"       # Pipeline passes: @formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd')
source_table = "orders"          # Pipeline passes: pipeline().parameters.source_table
target_lh    = "bronze_lh"       # Pipeline passes: pipeline().parameters.target_lh

# --- Rest of notebook uses the parameters ---
print(f"Running for load_date={load_date}, source={source_table}, target={target_lh}")

# Simulate the Bronze write that the pipeline would trigger
sample_rows = [
    (1001, "2024-01-15", 250.75, "SHIPPED"),
    (1002, "2024-01-15",  89.00, "PENDING"),
]
param_df = spark.createDataFrame(sample_rows, ["order_id", "order_date", "amount", "status"]) \
    .withColumn("_load_date",  F.lit(load_date)) \
    .withColumn("_source",     F.lit(source_table)) \
    .withColumn("_load_ts",    F.current_timestamp())

param_df.write.format("delta").mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable("bronze_param_demo")

print(f"Rows written to bronze_param_demo: {spark.table('bronze_param_demo').count()}")

# =============================================================================
# SECTION 6: Logging Pattern — What a Pipeline Run Writes
# In production, your pipeline writes to a log table after each run.
# Simulate that pattern here.
# =============================================================================

from datetime import datetime, timezone

# Simulate the kind of log entry a Pipeline would write after a Copy + Notebook run
log_entry = [(
    "run-abc-123",          # pipeline run ID (pipeline().RunId)
    "pl_brz_ingest",        # pipeline name
    "orders",               # table processed
    load_date,              # load date parameter
    150,                    # rows copied
    148,                    # rows written to Bronze (2 filtered)
    "SUCCESS",              # status
    datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
)]
log_schema = StructType([
    StructField("run_id",        StringType(),  True),
    StructField("pipeline_name", StringType(),  True),
    StructField("table_name",    StringType(),  True),
    StructField("load_date",     StringType(),  True),
    StructField("rows_copied",   IntegerType(), True),
    StructField("rows_written",  IntegerType(), True),
    StructField("status",        StringType(),  True),
    StructField("logged_at",     StringType(),  True),
])

log_df = spark.createDataFrame(log_entry, log_schema)
log_df.write.format("delta").mode("append").saveAsTable("pipeline_run_log")

print("Log entry written:")
spark.table("pipeline_run_log").show(truncate=False)

# =============================================================================
# SECTION 7: OneLake File Explorer — What It Sees (Parquet file inspection)
# After downloading a Parquet file via OneLake File Explorer,
# read it locally to inspect it. In Fabric, do this in a Notebook instead.
# =============================================================================

# In Fabric: read Parquet files from Files/ section
# (OneLake File Explorer would let you download these same files to your laptop)

# Write a sample Parquet file to Files/ so OneLake File Explorer can see it
sample_df = spark.table("silver_customers_df") if spark.catalog.tableExists("silver_customers_df") \
    else spark.createDataFrame([(1, "test")], ["id", "name"])

sample_df.write \
    .mode("overwrite") \
    .parquet("Files/exports/customers_export.parquet")

print("File written to Files/exports/ — visible in OneLake File Explorer under Files/exports/")

# Reading it back (what you'd do after inspecting the file)
read_back = spark.read.parquet("Files/exports/customers_export.parquet")
read_back.show()
