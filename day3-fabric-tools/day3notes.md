# Day 3 — Fabric Tools: Dataflow Gen2, Pipelines, Shortcuts & OneLake

---

## Table of Contents
1. [Recap: Where We Left Off](#1-recap-where-we-left-off)
2. [Dataflow Gen2 — What It Is and When to Use It](#2-dataflow-gen2--what-it-is-and-when-to-use-it)
3. [Building a Dataflow Gen2 — Step by Step](#3-building-a-dataflow-gen2--step-by-step)
4. [Data Pipeline — The Orchestration Layer](#4-data-pipeline--the-orchestration-layer)
5. [Data Pipeline Activities — What You Can Do](#5-data-pipeline-activities--what-you-can-do)
6. [Connecting a Dataflow Gen2 Inside a Pipeline](#6-connecting-a-dataflow-gen2-inside-a-pipeline)
7. [Shortcuts — Virtualising External Data in OneLake](#7-shortcuts--virtualising-external-data-in-onelake)
8. [OneLake File Explorer — Desktop Access to Fabric Data](#8-onelake-file-explorer--desktop-access-to-fabric-data)
9. [Fabric Tool Selection Guide — When to Use What](#9-fabric-tool-selection-guide--when-to-use-what)
10. [Fabric UI Tips and Navigation Tricks](#10-fabric-ui-tips-and-navigation-tricks)

---

## 1. Recap: Where We Left Off

### Day 2 Summary (What We Built)

```
Day 1: Understood what Fabric is — OneLake, workloads, capacity, Lakehouse concept
Day 2: Went hands-on with Lakehouses and Notebooks
  └── Delta Lake: ACID, time travel, MERGE, OPTIMIZE
  └── Bronze layer: append-only, strings, metadata columns
  └── Silver layer: typed, deduplicated, MERGE for idempotent reprocessing
  └── SQL Endpoint: auto-provisioned T-SQL access over Delta tables
  └── Spark via Notebooks: PySpark transforms, write modes
```

### Day 3 Goal: Learn the Fabric-Native Tools

Today is about the **tools that make Fabric different from raw Spark/Python**:

- **Dataflow Gen2** — Power Query-based visual ETL (no code needed)
- **Data Pipeline** — GUI-based orchestration (like ADF, but inside Fabric)
- **Shortcuts** — virtual pointers to external data without copying it
- **OneLake File Explorer** — mount OneLake as a drive on your laptop

By the end of today you will know which Fabric tool to reach for depending on who is doing the work and what the data source looks like.

---

## 2. Dataflow Gen2 — What It Is and When to Use It

### What Is Dataflow Gen2?

A **Dataflow Gen2** is a **visual, low-code ETL tool** built on **Power Query** (the same engine behind Excel and Power BI transformations). You connect to a source, apply transformations using a point-and-click UI, and write the output to a Lakehouse, Warehouse, or other Fabric destination.

```
Source (SQL Server, REST API, Excel, SharePoint, S3...)
        |
  Dataflow Gen2
  (Power Query UI — drag, click, transform)
        |
  Destination (Lakehouse table, Warehouse table, KQL database...)
```

**Gen2 vs Gen1:**

| | Dataflow Gen1 | Dataflow Gen2 |
|---|---|---|
| Engine | Power Query Mashup | Power Query Mashup |
| Output destination | Power BI Dataset only | Lakehouse, Warehouse, KQL, more |
| Scheduled refresh | Yes | Yes |
| Call from Pipeline | No | Yes |
| Staging Lakehouse | No | Yes (auto-created for spill) |
| Part of Fabric | No (Power BI feature) | Yes (Fabric workload) |

> **Key point:** Gen2 is the version you use inside Fabric. Gen1 belongs to Power BI and cannot write to a Lakehouse.

### When to Use Dataflow Gen2

| Scenario | Use Dataflow Gen2? |
|---|---|
| Business analyst wants to pull Excel + SharePoint into a Lakehouse | Yes — no code required |
| 100+ source connectors with simple column rename / filter / pivot | Yes |
| Need complex PySpark window functions or ML feature engineering | No — use a Notebook |
| Need to call stored procedures, run MERGE, or manage Delta log | No — use a Notebook or Pipeline |
| Quick one-time data load for a demo or prototype | Yes |
| Production pipeline with strict error handling and logging | Partial — wrap in a Pipeline |

```
Rule of thumb:
  Analyst + simple transform + 100+ connectors  →  Dataflow Gen2
  Engineer + complex logic + Delta control       →  Notebook
  Orchestration + scheduling + dependencies      →  Data Pipeline (wraps both)
```

### Dataflow Gen2 Architecture

```
Dataflow Gen2
  │
  ├── Source connector (500+ via Power Query)
  │     Examples: SQL Server, REST API, OData, Excel,
  │               Blob Storage, SharePoint, Salesforce, SAP
  │
  ├── Power Query Editor (browser-based)
  │     - Applied Steps (every transform recorded)
  │     - M language underneath (auto-generated)
  │     - Column profiling, data preview in browser
  │
  ├── Staging Lakehouse (auto-created by Fabric)
  │     - Spills intermediate data during large transforms
  │     - You don't manage this — Fabric handles it
  │
  └── Output Destination
        - Lakehouse table (Delta)
        - Fabric Warehouse table
        - Azure SQL Database
        - KQL Database
```

---

## 3. Building a Dataflow Gen2 — Step by Step

### Step 1: Create the Dataflow

```
Workspace → New → Dataflow Gen2
  → Opens the Power Query Online editor
```

### Step 2: Connect to a Source

```
Power Query editor → Get data
  → Choose connector (e.g., "Text/CSV", "SQL Server", "Web")
  → Enter connection details
  → Preview data appears in the editor
```

**Common source connectors used in projects:**

```
CSV / Excel       → Files/raw/ from Lakehouse or OneLake path
SQL Server        → Direct connection (needs gateway for on-prem)
REST API / OData  → Web connector → enter URL + auth headers
SharePoint List   → SharePoint Online connector
Azure Blob        → Azure Blob Storage connector
```

### Step 3: Apply Transformations (Power Query UI)

Every action you take in the UI creates an **Applied Step** — a recorded transform in M language:

```
Common transforms in the UI:

  Remove columns     → Home → Remove Columns
  Rename columns     → Double-click column header
  Filter rows        → Column header dropdown → Filter
  Change data type   → Column header icon → select type
  Add custom column  → Add Column → Custom Column → write M expression
  Group by           → Transform → Group By
  Merge queries      → Home → Merge Queries (like a JOIN)
  Append queries     → Home → Append Queries (like a UNION)
  Pivot / Unpivot    → Transform → Pivot Column / Unpivot Columns
```

**What M looks like under the hood (auto-generated):**

```m
let
    Source = Csv.Document(
        File.Contents("orders.csv"),
        [Delimiter=",", Columns=5, Encoding=1252]
    ),
    PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),
    ChangedType = Table.TransformColumnTypes(PromotedHeaders, {
        {"order_id",    Int64.Type},
        {"order_date",  type date},
        {"amount",      type number}
    }),
    FilteredRows = Table.SelectRows(ChangedType, each [amount] > 0),
    RenamedColumns = Table.RenameColumns(FilteredRows, {{"CUST_ID", "customer_id"}})
in
    RenamedColumns
```

You can switch to the **Advanced Editor** to write M directly, but the UI handles 90% of transforms without needing to know M.

### Step 4: Set the Output Destination

```
Power Query editor → bottom right: "Add data destination"
  → Choose: Lakehouse
  → Select workspace → select Lakehouse (e.g., silver_lh)
  → Table name: silver_orders_df   (name the target Delta table)
  → Update method: Replace (overwrite) or Append
  → Click "Save settings"
```

**Update methods:**

| Method | Behaviour | When to use |
|---|---|---|
| Replace | Drops and recreates the table on every refresh | Full load — small reference tables |
| Append | Adds rows to the existing table | Log-style / incremental append |

> There is no MERGE option in Dataflow Gen2. For upsert / SCD patterns you still need a Notebook.

### Step 5: Publish and Schedule

```
Home → Publish
  → Dataflow saves and validates
  → To schedule: open the Dataflow item → Settings → Schedule refresh
      Frequency: Daily / Hourly / Every N minutes (min 30 min)
      Time zone: set to UTC for consistency
```

---

## 4. Data Pipeline — The Orchestration Layer

### What Is a Data Pipeline?

A **Data Pipeline** in Fabric is a **visual workflow tool** (based on Azure Data Factory) that lets you:
- Chain activities in sequence or parallel
- Pass parameters between activities
- Add conditional logic (If Condition, Switch)
- Schedule runs on a cron-like trigger
- Monitor each run with a GUI

```
Data Pipeline
  ├── Activities (each does one job)
  │     ├── Copy Data        ← move data from A to B
  │     ├── Notebook         ← run a Fabric Notebook
  │     ├── Dataflow         ← run a Dataflow Gen2
  │     ├── Stored Procedure ← call a SQL stored procedure
  │     ├── If Condition      ← branch on a true/false expression
  │     ├── ForEach           ← loop over a list
  │     ├── Web              ← call a REST API
  │     └── Wait             ← pause N seconds (useful for throttling)
  │
  ├── Parameters             ← values passed in at runtime
  ├── Variables              ← mutable values within the run
  └── Triggers               ← Schedule / Event / Manual
```

### Pipeline vs Notebook for Orchestration

| | Data Pipeline | Notebook |
|---|---|---|
| Designed for | Workflow orchestration | Data transformation |
| Calls other items | Yes — Notebooks, Dataflows, Stored Procs | Yes — via mssparkutils.notebook.run() |
| Visual dependency graph | Yes | No |
| Conditional branching | Yes (If Condition activity) | Yes (Python if/else) |
| Retry on failure | Yes — per-activity retry settings | No (you code it yourself) |
| Scheduling | Yes — built-in triggers | No (must call from Pipeline or Spark Job Def) |
| Monitoring UI | Yes — per-run activity timeline | Notebook run history only |

> **Rule:** Use a Pipeline to **orchestrate**. Use a Notebook to **transform**. A Pipeline calls the Notebook — not the other way around.

---

## 5. Data Pipeline Activities — What You Can Do

### Copy Activity — Moving Data

The **Copy Activity** connects to 100+ sources and copies data into a Fabric destination. This is the standard way to do Bronze ingestion from external systems.

```
Copy Activity configuration:

  Source:
    Connection type: SQL Server / REST / Azure Blob / S3 / ...
    Connection: (linked service / connection reference)
    Table / query: dbo.orders  OR  SELECT * FROM orders WHERE date = '@{pipeline().parameters.load_date}'

  Destination:
    Lakehouse: bronze_lh
    Root folder: Tables  OR  Files
    Table name: bronze_orders  (for Tables destination)
    File path: raw/orders/     (for Files destination)
    Copy behaviour: Merge files / Flatten hierarchy / Preserve hierarchy

  Settings:
    Enable staging: No (for small loads)
    Data integration units (DIU): 4 (default) — increase for large tables
    Parallelism: 4 (default)
```

**Copy Activity source types used in Fabric projects:**

```
On-premises SQL Server   → needs Self-Hosted Integration Runtime (SHIR)
Azure SQL / Synapse      → direct, no gateway
REST API                 → Web connector, supports OAuth / API key
Azure Blob / ADLS Gen2   → direct
Dataverse / D365         → OData connector
SharePoint               → SharePoint connector
```

### Notebook Activity — Running Spark Code

```
Notebook Activity configuration:

  Notebook: select from workspace (e.g., nb_brz_ingest_generic)
  Base parameters:
    load_date:    @{formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd')}
    source_table: orders
  Timeout: 60 minutes
  Retry: 2 attempts, 5-minute interval
```

The parameters you set here map to the **parameter cell** in the Notebook.

### If Condition Activity — Branching

```
If Condition:
  Expression: @equals(activity('Copy_orders').output.rowsCopied, 0)

  If True:   → Send email / Write log / Skip downstream
  If False:  → Proceed to Notebook activity
```

### ForEach Activity — Looping

```
ForEach:
  Items: @pipeline().parameters.table_list
         (a JSON array: ["orders", "customers", "products"])
  Is Sequential: false  ← run all in parallel
  Batch count: 5        ← max 5 at once

  Inside ForEach:
    → Copy Activity (uses @item() to get current table name)
```

### Pipeline Expressions

Pipelines use **Azure Data Factory expression language** (`@{...}`) for dynamic values:

```
@pipeline().parameters.load_date          ← pipeline parameter
@pipeline().RunId                         ← unique ID for this run
@activity('Copy_orders').output.rowsCopied ← output of a previous activity
@formatDateTime(utcNow(), 'yyyy-MM-dd')   ← current date as string
@concat('bronze_', pipeline().parameters.table_name)  ← string concat
@equals(variables('row_count'), 0)        ← comparison (returns true/false)
@json(activity('Lookup_config').output.firstRow.config_json)  ← parse JSON
```

---

## 6. Connecting a Dataflow Gen2 Inside a Pipeline

The standard pattern for Fabric ingestion combines both tools:

```
Data Pipeline
  │
  ├── Activity 1: Dataflow Gen2  ← pull from source, land in Lakehouse
  │     (runs the Dataflow you built in Section 3)
  │
  ├── Activity 2: If Condition   ← check if rows were loaded
  │     Expression: @greater(activity('Dataflow1').output.rowsWritten, 0)
  │
  │     True →  Activity 3: Notebook  ← run Silver transform
  │     False → Activity 4: Web       ← call alert webhook
  │
  └── Trigger: Daily at 01:00 UTC
```

### How to Add a Dataflow Gen2 to a Pipeline

```
Pipeline canvas → Add activity → Dataflow
  → Settings tab:
      Dataflow: select from workspace (e.g., df_bronze_orders)
  → Connect the green arrow from the previous activity to this one
  → On success → next activity
  → On failure → alert activity
```

**Dataflow activity output properties you can reference:**

```
@activity('Dataflow1').output.rowsRead      ← rows read from source
@activity('Dataflow1').output.rowsWritten   ← rows written to destination
@activity('Dataflow1').output.dataRead      ← bytes read
@activity('Dataflow1').output.dataWritten   ← bytes written
```

---

## 7. Shortcuts — Virtualising External Data in OneLake

### What Is a Shortcut?

A **Shortcut** is a pointer — a virtual link inside OneLake that **appears as a folder or table** but the data physically lives elsewhere. No data is copied. Reads go directly to the source.

```
Without Shortcut:
  Source (ADLS Gen2 / S3 / GCS)
       |
       | Copy → costs time + money + storage
       ▼
  OneLake (copy of data)

With Shortcut:
  Source (ADLS Gen2 / S3 / GCS)
       ↑
       | Virtual pointer — no copy
  OneLake Shortcut
  (Fabric sees it as a local folder/table)
```

### Supported Shortcut Sources

| Source | What you can shortcut |
|---|---|
| Azure Data Lake Storage Gen2 | Folders or specific paths |
| Azure Blob Storage | Containers or folders |
| Amazon S3 | Buckets or prefixes |
| Google Cloud Storage | Buckets or prefixes |
| Another Fabric Lakehouse (same tenant) | Tables/ or Files/ folders |
| Another Fabric Lakehouse (different workspace) | Tables/ or Files/ folders |
| OneLake (any workspace) | Any path |

### Creating a Shortcut

```
Lakehouse → Files/ section → "..." menu → New shortcut
  → Choose source type (ADLS Gen2 / S3 / etc.)
  → Enter:
      URL: https://<account>.dfs.core.windows.net/<container>/<path>
      Authentication: Account key / SAS token / Service Principal
      Shortcut name: raw_erp_data   (how it appears in the Lakehouse)
  → Create
```

**Result:**
```
bronze_lh
  └── Files/
        └── raw_erp_data/    ← this is the Shortcut
              ├── orders.parquet
              └── customers.parquet
              (physically in ADLS Gen2 — no copy in OneLake)
```

### Shortcuts in Tables/ vs Files/

| | Shortcut in Files/ | Shortcut in Tables/ |
|---|---|---|
| Format required | Any (CSV, JSON, Parquet, images) | Delta Lake only |
| SQL Endpoint visibility | No | Yes — appears as a queryable table |
| Power BI Direct Lake | No | Yes |
| Spark readable | Yes | Yes |
| Use case | Raw / staging from external store | Sharing Delta tables across workspaces |

### Cross-Workspace Table Sharing via Shortcut

```
Workspace A: DS-Platform Ingestion
  lh_brz_plt
    Tables/
      brz_orders/   ← Delta table

Workspace B: DS-Domain A Data
  lh_slv_a
    Tables/
      brz_orders/   ← Shortcut pointing to Workspace A's table
                       (reads live Delta files, no copy)
```

This is how the Silver workspace in a production Fabric project reads Bronze tables without copying them.

---

## 8. OneLake File Explorer — Desktop Access to Fabric Data

### What Is OneLake File Explorer?

**OneLake File Explorer** is a **Windows desktop app** that mounts your Fabric OneLake as a drive (like OneDrive). You can browse Lakehouses, download files, and upload files directly from Windows Explorer — without opening the Fabric portal.

```
Windows Explorer
  └── OneLake - Contoso (mounted drive)
        └── My Workspace/
              └── bronze_lh.Lakehouse/
                    ├── Files/
                    │     └── raw/
                    │           └── orders.csv    ← drag and drop here to upload
                    └── Tables/
                          └── bronze_orders/
                                ├── _delta_log/
                                └── part-00001.parquet
```

### Installing and Using It

```
1. Download from: Microsoft Store → search "OneLake File Explorer"
2. Sign in with your Fabric (Microsoft 365) account
3. OneLake appears as a drive in Windows Explorer
4. Navigate to your workspace → Lakehouse → Files/
5. Drag and drop files to upload (goes into the Lakehouse Files/ section)
6. Download Parquet files for local inspection
```

### What It Is Good For

| Use case | Good? |
|---|---|
| Upload a CSV for a quick demo without using the portal | Yes |
| Browse Delta table Parquet files from your laptop | Yes |
| Download a large Parquet file for local debugging | Yes |
| Replace a production pipeline | No — no transformation, no scheduling |
| Access Tables/ folder (Delta) from Excel or Power BI Desktop | No — use SQL Endpoint or Semantic Model instead |

> **Key limitation:** OneLake File Explorer gives you file-level access. Delta tables appear as folders of Parquet files — you cannot query them as tables from the File Explorer. Use the SQL Endpoint or a Notebook for that.

---

## 9. Fabric Tool Selection Guide — When to Use What

### Decision Tree

```
Need to move data into Fabric?
  │
  ├── Source has 100+ connectors, analyst does it, simple transforms?
  │     → Dataflow Gen2
  │
  ├── Source is an on-prem/cloud database, production pipeline, need logging?
  │     → Data Pipeline (Copy Activity)
  │
  ├── Need complex transforms, PySpark, Delta MERGE, window functions?
  │     → Notebook (called from Pipeline)
  │
  └── Data already exists in ADLS/S3/another Lakehouse, no copy needed?
        → Shortcut

Need to browse/upload files without the portal?
  → OneLake File Explorer

Need to orchestrate multiple steps with dependencies and scheduling?
  → Data Pipeline (wraps Dataflows, Notebooks, Copy Activities)

Need T-SQL access to Delta tables without Spark?
  → Lakehouse SQL Endpoint (auto-provisioned, read-only)
```

### Full Comparison Table

| Tool | Who uses it | Code? | Scheduling | Output | Best for |
|---|---|---|---|---|---|
| Dataflow Gen2 | Analyst / Engineer | No (M under hood) | Yes (built-in) | Lakehouse / Warehouse table | Simple ETL, 100+ connectors |
| Notebook | Engineer | PySpark / SQL / Scala | Via Pipeline only | Anything in OneLake | Complex transforms, Delta control |
| Data Pipeline | Engineer | No (expressions) | Yes (built-in triggers) | Calls other items | Orchestration, scheduling, branching |
| Copy Activity (in Pipeline) | Engineer | No | Via Pipeline | Lakehouse Files/ or Tables/ | Bulk data movement from external sources |
| Shortcut | Engineer / Admin | No | N/A — live pointer | Virtual folder/table | Zero-copy access to external data |
| SQL Endpoint | Analyst / Engineer | T-SQL | N/A — read-only query | Query results | Ad-hoc SQL on Delta tables |
| OneLake File Explorer | Anyone | No | N/A | File upload/download | Quick local ↔ Fabric file transfer |
| Spark Job Definition | Engineer | Python script | Via Pipeline | Anything in OneLake | Production scripts without notebook overhead |

---

## 10. Fabric UI Tips and Navigation Tricks

### Workspace View

```
Fabric Portal → left sidebar → Workspaces → select your workspace
  → List view shows all items:  Lakehouses, Notebooks, Pipelines, Dataflows
  → Filter by type:  top of list → "Filter" dropdown → select item type
  → Pin workspace:   right-click workspace name → Pin to top
```

### Switching Between Lakehouse and SQL Endpoint

```
Open any Lakehouse item
  → Top-right toggle: "Lakehouse" ↔ "SQL analytics endpoint"
  Lakehouse view:   Spark / file explorer, table explorer, notebook launcher
  SQL endpoint view: T-SQL query editor, object explorer (like SSMS)
```

### Quick Item Creation Shortcuts

```
Inside a Lakehouse:
  → "Open notebook"       ← creates a Notebook already attached to this Lakehouse
  → "New dataflow Gen2"   ← creates a Dataflow with this Lakehouse as destination

Workspace ribbon:
  → "+ New" → shows all item types
  → Most recently used items appear at the top of the list
```

### Monitoring Pipeline Runs

```
Data Pipeline → "View run history" (top ribbon)
  → List of all runs with status (Succeeded / Failed / In progress)
  → Click a run → Gantt-style activity timeline
  → Click an activity → Input / Output / Error tab
      Output tab → shows rowsCopied, duration, throughput MB/s
      Error tab  → shows the full error message if the activity failed
```

### Monitoring Dataflow Refresh History

```
Workspace → find your Dataflow item → "..." → Refresh history
  → Each refresh: start time, duration, status, rows written
  → Failed refresh: click to see the error step in Power Query
```

### Keyboard Shortcuts in Notebooks

```
Esc → command mode (blue border)
Enter → edit mode (green border)

Command mode:
  A → insert cell above
  B → insert cell below
  D D → delete cell
  M → convert cell to Markdown
  Y → convert cell to Code
  Shift + Enter → run cell and move to next
  Ctrl + Enter  → run cell, stay on same cell
```

### Useful mssparkutils Commands

```python
# File operations
mssparkutils.fs.ls("Files/raw")                  # list files
mssparkutils.fs.mkdirs("Files/raw/orders")       # create folder
mssparkutils.fs.cp("Files/raw/a.csv", "Files/archive/a.csv")  # copy
mssparkutils.fs.mv("Files/raw/a.csv", "Files/archive/a.csv")  # move
mssparkutils.fs.rm("Files/raw/a.csv", False)     # delete file (False = not recursive)

# Call another notebook from a notebook
mssparkutils.notebook.run(
    "nb_silver_transform",
    timeout=3600,
    arguments={"load_date": "2024-01-15", "table": "orders"}
)

# Get a secret from Azure Key Vault
secret = mssparkutils.credentials.getSecret("my-keyvault-name", "db-password")

# Get the current notebook's context (useful inside pipeline runs)
context = mssparkutils.runtime.context
print(context["notebookId"])
print(context["pipelineRunId"])  # only set when called from a Pipeline
```

---

## Key Takeaways

1. **Dataflow Gen2** is the Power Query-based visual ETL tool inside Fabric — use it when a non-engineer needs to load data from 100+ sources with simple transforms; it cannot do MERGE or complex Delta operations
2. **Data Pipeline** is the orchestration layer — it calls Notebooks, Dataflows, and Copy Activities in order, handles retries, branching, and scheduling; it does not transform data itself
3. **Copy Activity** (inside a Pipeline) is the production way to bulk-load data from external sources into a Lakehouse; it needs a gateway for on-premises sources
4. **Shortcuts** are zero-copy virtual pointers to external data in ADLS Gen2, S3, GCS, or other Lakehouses — the data never moves into OneLake, queries go directly to the source
5. A Shortcut placed in `Tables/` with Delta format **appears as a queryable table** in the SQL Endpoint and can be used as a Power BI Direct Lake source — without copying any data
6. **OneLake File Explorer** mounts your Fabric workspace as a Windows drive — useful for quick file uploads and downloads, not a replacement for Pipelines or Dataflows
7. The choice of tool follows the user: analyst → Dataflow Gen2; engineer with complex logic → Notebook; orchestration → Pipeline; zero-copy external data → Shortcut
8. Pipeline expressions use `@{...}` syntax — `@pipeline().parameters.x`, `@activity('name').output.rowsCopied`, `@formatDateTime(utcNow(), 'yyyy-MM-dd')` are the ones you will use daily
9. Dataflow Gen2 supports Replace and Append output modes — there is no MERGE; for upsert patterns always use a Notebook with Delta MERGE
10. Every Notebook called from a Pipeline can receive parameters via the **parameter cell** — this is what makes one generic notebook reusable for all tables
