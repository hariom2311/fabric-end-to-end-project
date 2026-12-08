# Day 1 — Microsoft Fabric Introduction

---

## Table of Contents
1. [The Problem Before Fabric](#1-the-problem-before-fabric)
2. [What is Microsoft Fabric](#2-what-is-microsoft-fabric)
3. [Fabric Architecture — How It Works Internally](#3-fabric-architecture--how-it-works-internally)
4. [Fabric Components — The Workloads](#4-fabric-components--the-workloads)
5. [OneLake — The Storage Foundation](#5-onelake--the-storage-foundation)
6. [Is Fabric Free? Pricing Breakdown](#6-is-fabric-free-pricing-breakdown)
7. [Fabric vs Azure Synapse vs Databricks](#7-fabric-vs-azure-synapse-vs-databricks)
8. [Core Concepts You Must Know](#8-core-concepts-you-must-know)
9. [Fabric Trial — How to Start for Free](#9-fabric-trial--how-to-start-for-free)
10. [Navigating the Fabric UI](#10-navigating-the-fabric-ui)

---

## 1. The Problem Before Fabric

### The Old World: Fragmented Azure Data Stack (2018–2023)

Before Fabric, building an end-to-end data platform on Azure meant **stitching together 5–8 separate services**, each with its own billing, security model, and admin overhead.

**A typical Azure data pipeline looked like this:**

```
Raw Data Sources
     |
Azure Data Factory (ADF)    ← ETL / orchestration
     |
Azure Data Lake Storage Gen2 (ADLS)   ← raw storage
     |
Azure Databricks / Azure Synapse Analytics   ← transformation (Spark)
     |
Azure Synapse SQL Pool / Azure SQL DB   ← serving layer
     |
Power BI (separate tenant setup)    ← reporting
     |
Azure Purview    ← data governance / catalog
     |
Azure Monitor / Log Analytics    ← monitoring
```

**The pain points:**

| Problem | Real Impact |
|---|---|
| Each service is separate — different portals, different logins | Engineers context-switch constantly, slow onboarding |
| Security must be configured per service (IAM, RBAC, private endpoints) | Security misconfigurations, audit nightmares |
| Data copies everywhere — ADF stages data into ADLS, Databricks reads from ADLS, writes back | Latency + storage costs multiply |
| No unified compute — Synapse pool, Databricks cluster, ADF IR — three separate compute pricing models | Unpredictable bills |
| Power BI is disconnected — data must be published as datasets or DirectQuery connections | Stale reports, complex refresh pipelines |
| Governance scattered — Purview is bolted on, not built in | Data catalog not trusted by teams |

**The analogy:**
Using pre-Fabric Azure was like building a house where the plumbing, electrical, and HVAC were all made by different companies, used different standards, and required different contractors. Everything worked, but integration was your problem.

---

## 2. What is Microsoft Fabric

### Official Definition
Microsoft Fabric is an **all-in-one analytics platform** that brings together data engineering, data integration, data warehousing, real-time analytics, data science, and business intelligence into a **single unified SaaS (Software as a Service) experience**.

Announced at **Microsoft Build 2023** (May 2023). Generally available since **November 2023**.

### The Core Idea: One Platform, One Lake, One Bill

```
Before Fabric:
  ADF + ADLS + Synapse + Databricks + Power BI + Purview = 6 separate services

After Fabric:
  Microsoft Fabric = Data Factory + Lakehouse + Warehouse + Spark + Real-Time + Power BI (all in one)
```

Fabric is NOT a new compute engine. It is a **unification layer** built on top of existing Microsoft technologies:
- The Spark engine inside Fabric is the same engine from Azure Synapse
- Power BI inside Fabric is the same Power BI service
- The key innovation is: **shared storage (OneLake) + shared security + unified billing**

### What Makes Fabric Different

```
Traditional Azure (silo approach):
  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐
  │   ADF    │  │  Synapse │  │Databricks│  │ Power BI │
  │  (copy)  │  │  (copy)  │  │  (copy)  │  │  (copy)  │
  └──────────┘  └──────────┘  └──────────┘  └──────────┘
       |             |              |              |
  ADLS storage  SQL Pool storage  DBFS storage  Dataset storage

Microsoft Fabric (unified approach):
  ┌────────────────────────────────────────────────────┐
  │                  Microsoft Fabric                  │
  │  ┌────────┐ ┌────────┐ ┌────────┐ ┌────────────┐  │
  │  │Data    │ │Spark / │ │Real-   │ │  Power BI  │  │
  │  │Factory │ │Notebook│ │Time    │ │  Reports   │  │
  │  └────────┘ └────────┘ └────────┘ └────────────┘  │
  │                       │                            │
  │              ┌─────────────────┐                   │
  │              │    OneLake      │  ← ONE copy of    │
  │              │  (Delta Parquet)│    data for all   │
  │              └─────────────────┘    workloads      │
  └────────────────────────────────────────────────────┘
```

Every workload inside Fabric reads from and writes to **OneLake** — there is no data movement between services.

---

## 3. Fabric Architecture — How It Works Internally

### 3.1 Capacity — The Fundamental Unit

Fabric is a **capacity-based** platform. All compute in Fabric is purchased as "Capacity Units" (CUs) — also called **F SKUs**.

```
F2   = 2 CUs    (smallest — trial / dev)
F4   = 4 CUs
F8   = 8 CUs
F16  = 16 CUs
F32  = 32 CUs
F64  = 64 CUs
F128 = 128 CUs
F256 = 256 CUs
F512 = 512 CUs
F1024 = 1024 CUs (enterprise scale)
```

Think of CUs like a shared engine. All your Spark jobs, SQL queries, Power BI refreshes, and pipeline runs pull from the same CU pool.

### 3.2 Workspaces

A **Workspace** is like a folder/project — it groups related items together.

```
Fabric Tenant (your org)
  └── Workspace: "Sales Analytics"
        ├── Lakehouse: raw_data
        ├── Lakehouse: silver_data
        ├── Notebook: transform_sales.ipynb
        ├── Pipeline: daily_ingestion
        ├── Warehouse: sales_dwh
        └── Report: Sales Dashboard

  └── Workspace: "Finance Analytics"
        ├── Lakehouse: finance_raw
        ├── Notebook: reconciliation.ipynb
        └── Report: Finance KPIs
```

Workspaces are assigned to a **Fabric Capacity**. Items in a workspace share that capacity's CUs.

### 3.3 Items — Everything Is an Item

In Fabric, everything you create is called an **Item**:

| Item Type | What it is |
|---|---|
| Lakehouse | Delta Lake storage with SQL endpoint |
| Warehouse | Full T-SQL data warehouse |
| Notebook | Jupyter-style PySpark / Spark SQL notebook |
| Spark Job Definition | Standalone .py Spark script run on demand / schedule |
| Data Pipeline | ADF-style ETL orchestration |
| Dataflow Gen2 | Power Query / M-code based transformation |
| Eventstream | Real-time data ingestion (Kafka-like) |
| KQL Database | Kusto Query Language analytical store |
| Report | Power BI report |
| Semantic Model | Power BI dataset (DAX model) |
| Dashboard | Power BI dashboard |
| ML Model | Machine learning model artifact |
| ML Experiment | MLflow experiment tracking |

### 3.4 How Data Flows

```
External Sources (SQL Server, APIs, Files, Kafka, IoT Hub)
         |
         ▼
   ┌─────────────────────────────────┐
   │  Ingestion Layer                │
   │  - Data Pipeline (ADF engine)   │
   │  - Dataflow Gen2 (Power Query)  │
   │  - Eventstream (real-time)      │
   │  - Shortcut (zero-copy link)    │
   └─────────────────────────────────┘
         |
         ▼
   ┌─────────────────────────────────┐
   │  OneLake (Delta Parquet files)  │  ← one physical copy
   │  Lakehouse (Bronze/Silver/Gold) │
   └─────────────────────────────────┘
         |
         ▼
   ┌─────────────────────────────────┐
   │  Compute / Serving Layer        │
   │  - Spark (notebooks, jobs)      │
   │  - SQL Endpoint (auto on LH)    │
   │  - Warehouse (T-SQL DWH)        │
   │  - KQL Database (real-time)     │
   └─────────────────────────────────┘
         |
         ▼
   ┌─────────────────────────────────┐
   │  Reporting / Consumption        │
   │  - Power BI Reports             │
   │  - Semantic Models (DAX)        │
   │  - Excel / third-party tools    │
   └─────────────────────────────────┘
```

### 3.5 Delta Lake — The Storage Format

All data in Fabric Lakehouse is stored as **Delta Lake** (`.parquet` files + `_delta_log` transaction log).

```
OneLake / Lakehouse
  Tables/
    sales/
      _delta_log/      ← transaction log (ACID commits)
        00000.json
        00001.json
      part-00001.parquet
      part-00002.parquet
  Files/
    raw/
      orders_2024.csv   ← unstructured / staging files
```

Delta gives you:
- **ACID transactions** — no corrupt reads during writes
- **Time travel** — query data as of yesterday, last week
- **Schema evolution** — add columns without rewriting the table
- **Merge / Upsert** — `MERGE INTO` for SCD / CDC patterns

---

## 4. Fabric Components — The Workloads

### 4.1 Data Engineering (Spark / Lakehouse)

The **Data Engineering** workload is where most pipeline developers spend their time.

Key items:
- **Lakehouse** — primary storage item; has a SQL Endpoint automatically
- **Notebook** — PySpark / Spark SQL / Scala / R notebooks
- **Spark Job Definition** — submit `.py` files as scheduled Spark jobs
- **Data Pipeline** — orchestrate copy activities, notebook runs, stored procs

The Spark version in Fabric is **Apache Spark 3.4** (as of late 2024), running on the **Trident runtime**.

```python
# A Fabric notebook looks like this:
# (runs on Spark, not on your laptop)

df = spark.read.format("delta").load("Tables/sales")
df.filter(df.amount > 1000).groupBy("region").sum("amount").show()
```

### 4.2 Data Warehousing

The **Warehouse** workload gives you a full **T-SQL** data warehouse:
- Full DDL/DML: `CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`
- Stored procedures, views, functions
- Cross-database queries (query your Lakehouse tables from the Warehouse)
- Automatic columnar storage under the hood (Delta Parquet)

```sql
-- Run in Fabric Warehouse (T-SQL)
SELECT
    region,
    SUM(sales_amount) AS total_sales,
    COUNT(DISTINCT customer_id) AS unique_customers
FROM silver.sales_fact sf
JOIN silver.dim_region dr ON sf.region_id = dr.id
WHERE sf.sale_date >= '2024-01-01'
GROUP BY region
ORDER BY total_sales DESC;
```

### 4.3 Data Factory (Pipelines + Dataflows)

**Data Pipelines** — same engine as Azure Data Factory
- Copy Activity: move data from any source to OneLake
- 100+ connectors: SQL Server, Oracle, SAP, REST APIs, Blob, S3
- Activity chaining: If-condition, ForEach, Until, Switch
- Schedule / trigger-based execution

**Dataflow Gen2** — Power Query in the cloud
- Low-code / no-code transformations using M language
- Good for business analysts who know Excel's Power Query
- Destinations: Lakehouse, Warehouse, Azure SQL DB

### 4.4 Real-Time Intelligence

For streaming / event-driven data:
- **Eventstream** — ingest from Azure Event Hubs, IoT Hub, Kafka, custom apps
- **KQL Database** — time-series optimized store (like Azure Data Explorer)
- **KQL Queryset** — write Kusto queries against KQL DB
- **Real-Time Dashboard** — auto-refreshing dashboards on live data

```kql
// KQL query in Fabric Real-Time Intelligence
SensorData
| where timestamp > ago(1h)
| summarize avg_temp = avg(temperature) by deviceId, bin(timestamp, 5m)
| order by timestamp desc
```

### 4.5 Data Science

For ML workflows:
- **ML Experiment** — MLflow experiment tracking (parameters, metrics, artifacts)
- **ML Model** — register and version trained models
- **Notebook** — same PySpark notebook, but with MLflow integration built in

```python
# ML in Fabric notebook
import mlflow
from sklearn.ensemble import RandomForestClassifier

with mlflow.start_run():
    model = RandomForestClassifier(n_estimators=100)
    model.fit(X_train, y_train)
    mlflow.log_metric("accuracy", accuracy_score(y_test, model.predict(X_test)))
    mlflow.sklearn.log_model(model, "model")
```

### 4.6 Power BI

Power BI is **natively embedded** in Fabric:
- Create reports directly against Lakehouse tables (no export needed)
- **Direct Lake** mode — Power BI reads Delta Parquet directly from OneLake (faster than DirectQuery, no import refresh lag)
- Semantic models (DAX datasets) live in the same workspace as your data

---

## 5. OneLake — The Storage Foundation

### What is OneLake?

**OneLake** is Fabric's unified storage layer. It is:
- **Automatically provisioned** when you enable Fabric — no ADLS account to create
- **One per tenant** — all workspaces across your entire org share one OneLake
- **Delta Parquet format** — all Lakehouse tables are Delta files underneath
- **ADLS Gen2 compatible** — existing tools (ADF, Databricks, Azure Storage Explorer) can read it via the OneLake endpoint

### OneLake Hierarchy

```
OneLake (tenant-level)
  └── Workspace: "Sales-Analytics"
        └── Lakehouse: "bronze_lh"
              ├── Tables/        ← Delta Lake tables (Spark / SQL readable)
              │     ├── orders/
              │     └── customers/
              └── Files/         ← raw files (CSV, JSON, Parquet, images)
                    └── raw/
```

### Shortcuts — Zero-Copy Data Access

A **Shortcut** is a pointer from OneLake to data in another location, without copying it.

```
OneLake Lakehouse
  Tables/
    external_sales/  ← Shortcut → points to → AWS S3 bucket (no data moved)
    gcp_data/        ← Shortcut → points to → Google Cloud Storage
    adls_raw/        ← Shortcut → points to → existing ADLS Gen2 account
```

Use cases:
- Access existing ADLS data in Fabric without migration
- Multi-cloud data federation (S3, GCS, ADLS all visible in one Lakehouse)
- Avoid data duplication costs

---

## 6. Is Fabric Free? Pricing Breakdown

> This is the most important question for the class. Let's be very clear about what is free, what costs money, and how to avoid bills.

### 6.1 The 60-Day Free Trial

**YES — Microsoft Fabric has a free 60-day trial.**

| What you get in the trial | Details |
|---|---|
| **F64 Fabric capacity** | Equivalent to ~32 Databricks DBUs/hour — substantial compute |
| **All Fabric workloads** | Spark, Warehouse, Data Factory, Real-Time, Power BI, Data Science |
| **OneLake storage** | Included during trial |
| **Duration** | 60 days from activation |
| **Credit card required?** | No — you only need a Microsoft 365 / Azure AD work/school account |

**How to activate:**
1. Go to `app.fabric.microsoft.com`
2. Sign in with a work or school Microsoft account (personal @hotmail.com / @gmail.com does NOT work)
3. Click "Start trial" on the prompt — it activates an F64 capacity on your tenant

**Restriction:** You need an **organizational (work/school) Microsoft account**. Personal Microsoft accounts cannot start a Fabric trial. If you have an Azure subscription, you can also purchase Fabric capacity there.

### 6.2 What is Free Forever (No Trial Needed)

| Free Feature | Details |
|---|---|
| **Power BI Free (per user)** | Create and view reports in your own workspace |
| **OneLake storage** | You pay only for storage used (no minimum) |
| **Fabric homepage / UI** | Browse, navigate, create workspaces |

**What is NOT free:** any compute workload. Running a Spark notebook, executing a pipeline, refreshing a Dataflow, running a SQL query in Warehouse — all of these consume **Capacity Units (CUs)** and cost money after the trial.

### 6.3 Fabric Capacity Pricing (Post-Trial)

Fabric is billed **per hour per CU** in two purchasing models:

**Pay-as-you-go (no commitment):**

| SKU | CUs | Approx. USD/hour | Approx. USD/month (24×7) |
|---|---|---|---|
| F2  | 2  | ~$0.36/hr  | ~$262/mo  |
| F4  | 4  | ~$0.72/hr  | ~$525/mo  |
| F8  | 8  | ~$1.44/hr  | ~$1,050/mo  |
| F16 | 16 | ~$2.88/hr  | ~$2,100/mo  |
| F32 | 32 | ~$5.76/hr  | ~$4,200/mo  |
| F64 | 64 | ~$11.52/hr | ~$8,400/mo  |

> Prices are approximate as of late 2024 (East US region). Check the Azure pricing calculator for current rates.

**Reserved capacity (1-year or 3-year commitment):** ~37–55% discount over pay-as-you-go.

**Key insight for cost control:**

```
You can PAUSE a Fabric capacity when not in use.

Paused capacity = $0/hour (you still pay for OneLake storage).
Resume it in ~2 minutes when needed.

For a learning environment, pause after each session:
  F2 capacity, 2 hours/day, 20 days/month = 2 × $0.36 × 40 hours = ~$14.40/month
```

### 6.4 OneLake Storage Pricing

OneLake storage is billed separately from compute:

| Item | Price |
|---|---|
| OneLake storage | ~$0.023 per GB/month (same as ADLS Gen2) |
| OneLake egress (reading data out to other regions/clouds) | Standard Azure egress rates |
| Shortcuts to external storage | Free (you pay the source's storage costs) |

For a learning project with a few GB of sample data: **less than $1/month** in storage.

### 6.5 Power BI Licensing (Separate from Fabric Capacity)

This is a common confusion point:

| License | What it covers | Cost |
|---|---|---|
| **Power BI Free** | Create reports, view in My Workspace only | Free |
| **Power BI Pro** | Share reports with others, collaborate | ~$10/user/month |
| **Power BI Premium Per User (PPU)** | All Pro features + premium features (paginated reports, AI) | ~$20/user/month |
| **Fabric Capacity (F SKU)** | Includes Power BI Premium features for the workspace, all Fabric workloads | Capacity price above |

If your organization has a **Fabric F64+ capacity**, users can **view** Power BI reports without Pro licenses. To **create and publish** reports, you still need Power BI Pro or PPU unless the workspace is on Fabric capacity.

**For this class:** With the Fabric trial, you get F64 capacity — Power BI Premium features are included. No separate Power BI Pro license needed for class exercises.

### 6.6 Cost Summary for This Class

| Scenario | Cost |
|---|---|
| **60-day trial** | Free — use this for all class exercises |
| **After trial — pause when not using** | F2 ~$14/month if used 2 hrs/day |
| **OneLake storage for class data** | <$1/month |
| **A team running F64 24×7 in production** | ~$8,400/month |

**Recommendation:** Use the trial for the duration of this course. If you need Fabric after 60 days for personal projects, buy F2 pay-as-you-go and pause it when not in use.

---

## 7. Fabric vs Azure Synapse vs Databricks

| Feature | Microsoft Fabric | Azure Synapse Analytics | Azure Databricks |
|---|---|---|---|
| **Type** | Unified SaaS platform | PaaS data platform | PaaS Spark platform |
| **Spark engine** | Apache Spark 3.4 (Trident runtime) | Apache Spark 3.x | Apache Spark (latest, proprietary Delta Engine) |
| **SQL Warehouse** | T-SQL Warehouse (serverless style) | Dedicated SQL Pool + Serverless SQL | Databricks SQL (Photon engine) |
| **Storage** | OneLake (Delta Parquet, auto-provisioned) | ADLS Gen2 (you provision) | DBFS / ADLS Gen2 (you provision) |
| **Data integration** | Data Factory built in | Synapse Pipelines (ADF engine) | Delta Live Tables, dbt via partner |
| **Power BI** | Native — Direct Lake mode | Separate (linked service) | Separate (connector) |
| **Real-time** | Eventstream + KQL DB built in | Stream Analytics (separate) | Structured Streaming |
| **Governance** | Microsoft Purview integrated | Purview optional | Unity Catalog (separate) |
| **Pricing model** | CU-based (capacity) | Mixed: pool hours + serverless | DBU-based per node |
| **Setup complexity** | Low — SaaS, no infra | Medium — provision pools, networks | Medium-High — cluster configs |
| **Best for** | Teams wanting one-stop-shop on Azure | Existing Synapse users, SQL-first teams | Spark-heavy workloads, ML-first teams |

### When to choose Fabric
- Greenfield (new) Azure data platform
- Team uses Power BI already
- Want to minimize infrastructure management
- Mixed team (SQL analysts + data engineers + BI developers)

### When to choose Databricks
- Heavy ML / AI workload (better ML tooling, MLflow native)
- Multi-cloud (Databricks runs on Azure, AWS, GCP — Fabric is Azure only)
- Need Delta Sharing with non-Azure partners
- Team is Spark-expert-heavy

### Is Synapse going away?
Microsoft has not announced EOL for Synapse, but new investments are going to Fabric. Synapse users are encouraged to migrate to Fabric over time.

---

## 8. Core Concepts You Must Know

### 8.1 Medallion Architecture in Fabric

Fabric is designed around the **Medallion (Bronze / Silver / Gold)** pattern:

```
Bronze Lakehouse  →  Silver Lakehouse  →  Gold Lakehouse / Warehouse
  (raw, as-is)       (cleaned, typed)      (business-ready aggregates)

  ingestion             transform               serve
  pipelines             notebooks            SQL endpoint
  Shortcuts             Spark jobs            Power BI
```

This is the architecture we will build in this course — an end-to-end pipeline through all three layers.

### 8.2 Lakehouse vs Warehouse — When to Use Which

| | Lakehouse | Warehouse |
|---|---|---|
| **Storage format** | Delta Parquet (Files + Tables) | Delta Parquet (Tables only) |
| **Query engine** | Spark SQL + auto SQL Endpoint | Full T-SQL engine |
| **DML support** | Via Spark (`MERGE`, `UPDATE`) | Full T-SQL DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`) |
| **Best for** | Data engineers, raw + silver layer | SQL analysts, gold layer, reporting |
| **Unstructured files** | Yes (Files section) | No |
| **Cross-item queries** | Via Spark or SQL Endpoint | Native T-SQL cross-db queries |

**Rule of thumb for this course:**
- Raw and Silver transformations → **Lakehouse + Notebook (Spark)**
- Gold / reporting layer → **Warehouse (T-SQL) or Lakehouse SQL Endpoint**
- Reports → **Power BI with Direct Lake**

### 8.3 Direct Lake — The Power BI Superpower

Direct Lake is Fabric's proprietary Power BI connection mode:

```
Traditional Power BI modes:
  Import   → copies data into Power BI memory (refresh needed, can go stale)
  DirectQuery → live query at report open (slow, hits database every click)

Fabric Direct Lake mode:
  → Power BI reads Delta Parquet files directly from OneLake
  → No data copy (like DirectQuery)
  → Fast as Import (columnar files, cached in memory on demand)
  → Auto-syncs when Delta table changes (no scheduled refresh needed)
```

This is only available when the Lakehouse is on a Fabric capacity.

### 8.4 Fabric Items and Workload Mapping

```
Data Engineering experience  → Lakehouse, Notebook, Spark Job, Pipeline
Data Factory experience      → Data Pipeline, Dataflow Gen2
Data Warehousing experience  → Warehouse
Real-Time Intelligence       → Eventstream, KQL Database, KQL Queryset
Data Science experience      → Notebook, ML Experiment, ML Model
Power BI / Reporting         → Semantic Model, Report, Dashboard, Metric
```

You switch between experiences using the **left-side experience switcher** in the Fabric UI.

---

## 9. Fabric Trial — How to Start for Free

### Step 1: Check Account Requirements

You need:
- A **Microsoft work or school account** (e.g., `name@yourcompany.com`, `name@university.edu`)
- The account must be in a **Microsoft 365 / Azure AD tenant**
- The tenant admin must allow Fabric trial (most do by default)

You CANNOT use:
- Personal Microsoft accounts (`@outlook.com`, `@hotmail.com`, `@live.com`)
- Personal Gmail / Yahoo accounts

### Step 2: Activate the Trial

1. Open a browser → go to `https://app.fabric.microsoft.com`
2. Sign in with your work/school Microsoft account
3. If Fabric is not enabled, you'll see a banner: **"Try Microsoft Fabric free"**
4. Click it → agree to terms → trial starts immediately
5. An **F64 Fabric capacity** is provisioned in your tenant

If you are a tenant admin and want to enable it for the whole org:
- Go to Microsoft 365 Admin Center → Settings → Org settings → Microsoft Fabric → Enable

### Step 3: Create Your First Workspace

1. In Fabric, click **Workspaces** in the left panel
2. Click **New workspace**
3. Name: `fabric-learning` (or any name)
4. Click **Advanced** → Assign to your trial capacity
5. Click **Apply**

A workspace on Fabric capacity unlocks all Fabric features (Lakehouse, Warehouse, Notebooks, etc.).

### Step 4: Create Your First Lakehouse

1. Inside your workspace, click **New** → **Lakehouse**
2. Name: `bronze_lakehouse`
3. Click **Create**

You'll see:
- **Tables/** folder — for Delta Lake managed tables
- **Files/** folder — for raw files
- **SQL Endpoint** — auto-provisioned (query Lakehouse via T-SQL)

### Step 5: Verify — Upload a Sample File

1. In the Lakehouse **Files** section, click **Upload** → **Upload files**
2. Upload any CSV file
3. Right-click the file → **Load to Delta table**
4. Fabric converts your CSV to a Delta table automatically
5. Click the table → preview data

You now have a working Fabric Lakehouse.

---

## 10. Navigating the Fabric UI

### Main Navigation

```
Left sidebar:
  Home          → Recents, recommended, quick actions
  OneLake       → Browse all data items across workspaces
  Create        → Create any Fabric item
  Workspaces    → List all your workspaces
  
Top toolbar:
  Experience switcher (bottom-left icon) → switch between Data Engineering,
                                           Data Factory, Data Warehouse,
                                           Real-Time Intelligence, Data Science,
                                           Power BI experiences
```

### Key Pages to Know

| Page | How to reach | What you do there |
|---|---|---|
| Workspace | Workspaces → click your workspace | See all items, create new ones |
| Lakehouse explorer | Click a Lakehouse item | Browse tables, files, run SQL |
| Notebook editor | Click a Notebook item | Write PySpark / Spark SQL |
| Pipeline canvas | Click a Pipeline item | Build ADF-style pipelines visually |
| Warehouse query editor | Click a Warehouse item | Write T-SQL queries |
| OneLake File Explorer | Download desktop app | Browse OneLake like Windows Explorer |
| Capacity admin portal | Settings → Admin portal → Capacities | Monitor CU usage, pause capacity |

### Monitoring Your Capacity (Avoid Surprise Bills)

The **Microsoft Fabric Capacity Metrics App** is a Power BI report you install from AppSource:
- Shows CU usage by workload, by workspace, by time
- Alerts if you're near capacity throttling
- Essential for understanding what's consuming resources

Install it from: `https://appsource.microsoft.com` → search "Fabric Capacity Metrics"

---

## Key Takeaways

1. Fabric solves the fragmentation problem of the old Azure data stack — one platform, one lake, one billing model
2. OneLake is the foundation — Delta Parquet files, one per tenant, shared by all workloads
3. All workloads (Spark, SQL, Power BI, real-time, ML) read from and write to the same OneLake data — no copies
4. The **60-day free trial** gives you an F64 capacity — use it for this entire course
5. After the trial, Fabric is NOT free — but an F2 paused when idle costs ~$14/month for 2 hrs/day usage
6. Personal Microsoft accounts cannot access Fabric trial — you need a work or school account
7. Lakehouse (Spark) is for engineering; Warehouse (T-SQL) is for SQL analysts; both read the same Delta files
8. Direct Lake mode in Power BI is Fabric's killer feature — no import refresh, no DirectQuery slowness
9. The Medallion architecture (Bronze → Silver → Gold) is the design pattern we follow throughout this course
10. Shortcuts let you access data from ADLS, S3, and GCS inside OneLake without copying it
