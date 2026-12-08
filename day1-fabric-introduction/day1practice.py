"""
Day 1 - Microsoft Fabric Introduction
Topics: Exploring Fabric via Python SDK, connecting to Lakehouse,
        reading Delta tables, understanding OneLake structure
"""

# =====================================================================
# NOTE: Run this script inside a Fabric Notebook (not locally).
# In Fabric notebooks, SparkSession is pre-created as `spark`.
# No need to install anything — Spark is already running on the cluster.
# =====================================================================


# =============================================================
# 1. Check the Spark version running in Fabric
# =============================================================
# Fabric uses the Trident runtime (Apache Spark 3.4+).
# This confirms you are connected to Fabric's Spark engine.

print("=" * 60)
print(f"Spark version  : {spark.version}")
print(f"App name       : {spark.sparkContext.appName}")
print(f"Master         : {spark.sparkContext.master}")
print(f"Default cores  : {spark.sparkContext.defaultParallelism}")
print("=" * 60)


# =============================================================
# 2. Create a sample DataFrame — simulating Bronze layer data
# =============================================================
# In real Fabric pipelines, this data comes from external sources.
# Here we create it manually to explore Spark inside Fabric.

data = [
    (1,  "Alice",   "Engineering", 85000.0, "2023-01-15", "India"),
    (2,  "Bob",     "Sales",       60000.0, "2022-06-20", "USA"),
    (3,  "Carol",   "Engineering", 92000.0, "2021-03-10", "UK"),
    (4,  "Dave",    "Sales",       58000.0, "2023-07-01", "India"),
    (5,  "Eve",     "HR",          55000.0, "2020-11-25", "USA"),
    (6,  "Frank",   "Engineering", 78000.0, "2019-05-14", "Germany"),
    (7,  "Grace",   "HR",          61000.0, "2022-09-30", "India"),
    (8,  "Hank",    "Sales",       67000.0, "2021-12-05", "UK"),
    (9,  "Ivy",     "Engineering", 95000.0, "2020-02-28", "USA"),
    (10, "Jack",    "HR",          53000.0, "2023-04-18", "Germany"),
]

columns = ["emp_id", "name", "department", "salary", "join_date", "country"]

df = spark.createDataFrame(data, columns)

print("\n--- Sample Employee DataFrame (Bronze layer simulation) ---")
df.show()


# =============================================================
# 3. Inspect the schema
# =============================================================
# Always inspect the schema when working with a new dataset.
# Notice: salary is Double, emp_id is Long — Spark inferred these
# from the Python values.

print("--- Schema (inferred) ---")
df.printSchema()

print(f"Row count    : {df.count()}")
print(f"Columns      : {df.columns}")
print(f"Dtypes       : {df.dtypes}")


# =============================================================
# 4. Define an explicit schema using StructType
# =============================================================
# In production Fabric pipelines, always define schemas explicitly.
# inferSchema reads the data twice and can get types wrong on messy data.

from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DoubleType, DateType
)

schema = StructType([
    StructField("emp_id",     IntegerType(), False),   # not nullable
    StructField("name",       StringType(),  True),
    StructField("department", StringType(),  True),
    StructField("salary",     DoubleType(),  True),
    StructField("join_date",  StringType(),  True),    # keep as string for now
    StructField("country",    StringType(),  True),
])

df_typed = spark.createDataFrame(data, schema)

print("\n--- Schema (explicit — emp_id as Integer, salary as Double) ---")
df_typed.printSchema()


# =============================================================
# 5. Write to Fabric Lakehouse (Delta table)
# =============================================================
# In Fabric, the default Lakehouse is attached to the notebook.
# Writing to "Tables/" creates a managed Delta table in OneLake.
#
# UNCOMMENT the lines below when running inside a Fabric notebook
# with a Lakehouse attached.

# df_typed.write \
#     .format("delta") \
#     .mode("overwrite") \
#     .saveAsTable("bronze_employees")

# print("\n--- Written to Lakehouse as Delta table: bronze_employees ---")


# =============================================================
# 6. Read back from Lakehouse (Delta table)
# =============================================================
# After writing, read it back to confirm the round-trip.
#
# UNCOMMENT when a Lakehouse is attached.

# df_read = spark.read.format("delta").load("Tables/bronze_employees")
# print("\n--- Read back from Delta table ---")
# df_read.show()
# df_read.printSchema()


# =============================================================
# 7. Basic transformations — preview what Silver layer does
# =============================================================
# Silver layer: clean types, remove nulls, standardize columns.
# We'll do this fully in Day 2 — here just a preview.

from pyspark.sql.functions import col, upper, to_date, current_timestamp

df_silver_preview = df_typed \
    .withColumn("department", upper(col("department"))) \
    .withColumn("join_date",  to_date(col("join_date"), "yyyy-MM-dd")) \
    .withColumn("ingested_at", current_timestamp()) \
    .filter(col("salary") > 55000)

print("\n--- Silver layer preview (dept uppercased, date parsed, salary filtered) ---")
df_silver_preview.show()
df_silver_preview.printSchema()


# =============================================================
# 8. Simple aggregation — preview of Gold layer
# =============================================================
# Gold layer: business-ready aggregates consumed by Power BI.

from pyspark.sql.functions import avg, count, max as spark_max, round as spark_round

df_gold_preview = df_typed \
    .groupBy("department") \
    .agg(
        count("emp_id").alias("headcount"),
        spark_round(avg("salary"), 2).alias("avg_salary"),
        spark_max("salary").alias("max_salary")
    ) \
    .orderBy("headcount", ascending=False)

print("\n--- Gold layer preview (department aggregates) ---")
df_gold_preview.show()


print("\nDay 1 practice complete.")
print("Next: Day 2 — Lakehouse deep dive, reading files, writing Delta tables.")
