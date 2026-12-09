# Day 2 — PySpark Practice Code
# Run these in a Fabric Notebook attached to your bronze_lh and silver_lh Lakehouses

# =============================================================================
# SECTION 1: Exploring the Lakehouse
# =============================================================================

# List files in the Files/ section of the attached Lakehouse
mssparkutils.fs.ls("Files/")

# List files in a subfolder
mssparkutils.fs.ls("Files/raw/")

# Check if a path exists
mssparkutils.fs.exists("Files/raw/orders.csv")

# =============================================================================
# SECTION 2: Creating Sample Data (for exercises without a real source)
# =============================================================================

from pyspark.sql import functions as F
from pyspark.sql.types import *

# Create a sample orders DataFrame (mimics raw CSV from source)
sample_orders = [
    ("1001", "C-100", "2024-01-10", "250.75", "  shipped  "),
    ("1002", "C-101", "2024-01-11", "89.00",  "pending"),
    ("1003", "C-100", "2024-01-12", "-15.00", "CANCELLED"),   # negative amount — bad data
    ("1004", None,    "2024-01-13", "320.00", "SHIPPED"),     # null customer_id
    ("1005", "C-102", "2024-01-14", "175.50", "  Shipped  "), # messy casing
    ("1001", "C-100", "2024-01-10", "250.75", "shipped"),     # duplicate of row 1
    (None,   "C-103", "2024-01-15", "99.99",  "PENDING"),     # null order_id
]

schema = StructType([
    StructField("order_id",     StringType(), True),
    StructField("customer_id",  StringType(), True),
    StructField("order_date",   StringType(), True),
    StructField("amount",       StringType(), True),
    StructField("status",       StringType(), True),
])

raw_df = spark.createDataFrame(sample_orders, schema)
raw_df.show(truncate=False)
raw_df.printSchema()

# =============================================================================
# SECTION 3: Bronze Ingestion Pattern
# =============================================================================

# Add Bronze metadata columns
bronze_df = raw_df \
    .withColumn("_load_timestamp", F.current_timestamp()) \
    .withColumn("_source_file", F.lit("Files/raw/orders/2024-01-15.csv"))

bronze_df.show(truncate=False)

# Write to Bronze Lakehouse (Tables/ section)
bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("bronze_orders")

print("Bronze orders written successfully.")
print(f"Row count: {spark.table('bronze_orders').count()}")

# =============================================================================
# SECTION 4: Silver Transformation Pattern
# =============================================================================

# Read from Bronze
bronze_read_df = spark.table("bronze_orders")

# Step 1: Cast types
typed_df = bronze_read_df \
    .withColumn("order_id",    F.col("order_id").cast(IntegerType())) \
    .withColumn("customer_id", F.col("customer_id").cast(IntegerType())) \
    .withColumn("order_date",  F.col("order_date").cast(DateType())) \
    .withColumn("amount",      F.col("amount").cast(DoubleType())) \
    .withColumn("status",      F.upper(F.trim(F.col("status"))))

# Step 2: Filter out nulls and bad values
clean_df = typed_df \
    .filter(F.col("order_id").isNotNull()) \
    .filter(F.col("customer_id").isNotNull()) \
    .filter(F.col("amount") > 0)

# Step 3: Deduplicate (keep one row per order_id)
deduped_df = clean_df.dropDuplicates(["order_id"])

# Step 4: Drop Bronze metadata columns
silver_df = deduped_df.drop("_load_timestamp", "_source_file")

silver_df.show(truncate=False)
silver_df.printSchema()
print(f"Silver row count: {silver_df.count()}")

# Step 5: Write to Silver Lakehouse
silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_orders")

print("Silver orders written successfully.")

# =============================================================================
# SECTION 5: Delta Lake Time Travel
# =============================================================================

# View Delta table history
display(spark.sql("DESCRIBE HISTORY silver_orders"))

# Read a specific version
df_v0 = spark.read.format("delta").option("versionAsOf", 0).load("Tables/silver_orders")
df_v0.show()

# Read as of a timestamp
# df_ts = spark.read.format("delta") \
#     .option("timestampAsOf", "2024-01-15 02:00:00") \
#     .load("Tables/silver_orders")

# SQL time travel
spark.sql("SELECT * FROM silver_orders VERSION AS OF 0").show()

# =============================================================================
# SECTION 6: MERGE (Upsert) Pattern
# =============================================================================

from delta.tables import DeltaTable

# Simulate incoming updates: order 1001 gets a status update, new order 2001 arrives
updates_data = [
    (1001, 100, "2024-01-10", 250.75, "DELIVERED"),   # existing — status changed
    (2001, 104, "2024-01-16", 410.00, "PENDING"),     # new order
]
updates_schema = StructType([
    StructField("order_id",    IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("order_date",  DateType(),    True),
    StructField("amount",      DoubleType(),  True),
    StructField("status",      StringType(),  True),
])
updates_df = spark.createDataFrame(updates_data, updates_schema)

# MERGE into Silver orders
target = DeltaTable.forName(spark, "silver_orders")

target.alias("tgt").merge(
    updates_df.alias("src"),
    "tgt.order_id = src.order_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()

print("MERGE complete.")
spark.table("silver_orders").show()

# =============================================================================
# SECTION 7: Spark SQL in Fabric Notebooks
# =============================================================================

# Aggregation query
spark.sql("""
    SELECT
        status,
        COUNT(*)          AS order_count,
        SUM(amount)       AS total_revenue,
        AVG(amount)       AS avg_order_value,
        MIN(order_date)   AS earliest_order,
        MAX(order_date)   AS latest_order
    FROM silver_orders
    GROUP BY status
    ORDER BY total_revenue DESC
""").show()

# Create a temp view for further analysis
spark.table("silver_orders").createOrReplaceTempView("orders_view")

spark.sql("""
    SELECT
        order_date,
        SUM(amount) AS daily_revenue
    FROM orders_view
    GROUP BY order_date
    ORDER BY order_date
""").show()

# =============================================================================
# SECTION 8: Null Check Helper
# =============================================================================

def null_counts(df):
    """Print null count per column in a DataFrame."""
    null_df = df.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c)
        for c in df.columns
    ])
    null_df.show()

print("Null counts in bronze_orders:")
null_counts(spark.table("bronze_orders"))

print("Null counts in silver_orders:")
null_counts(spark.table("silver_orders"))

# =============================================================================
# SECTION 9: Delta Maintenance
# =============================================================================

# Optimize (compact small files)
spark.sql("OPTIMIZE silver_orders")

# Optimize with Z-ORDER (compact + sort by order_date for filter queries)
spark.sql("OPTIMIZE silver_orders ZORDER BY (order_date)")

# Check table details
spark.sql("DESCRIBE DETAIL silver_orders").show(vertical=True)

# Vacuum (remove files older than 7 days that are no longer in the Delta log)
# WARNING: this removes time travel history older than the retention period
spark.sql("VACUUM silver_orders RETAIN 168 HOURS")  # 168 hours = 7 days

# =============================================================================
# SECTION 10: Cross-Lakehouse Read (if you have both bronze_lh and silver_lh)
# =============================================================================

# Read from a different Lakehouse in the same workspace
# (Attach this notebook to silver_lh, then read from bronze_lh by name)
# df_bronze = spark.table("bronze_lh.bronze_orders")

# Read from a Lakehouse in a different workspace (full ABFSS path)
# df_other = spark.read.format("delta").load(
#     "abfss://<workspace-id>@onelake.dfs.fabric.microsoft.com/<lakehouse-id>.Lakehouse/Tables/bronze_orders"
# )
