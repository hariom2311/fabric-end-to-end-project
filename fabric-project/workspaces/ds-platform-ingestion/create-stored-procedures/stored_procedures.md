# Stored Procedures — ds-platform-ingestion

**Database:** `sqldb_plt` (SQL Database in Microsoft Fabric)  
**Schema:** `dbo`  
**File:** `all_stored_procedures.sql` — run once against `sqldb_plt`, in order 1–7.  
All procedures use `CREATE OR ALTER` and are safe to re-run.

---

## Overview

These 7 stored procedures form the operational backbone of the medallion pipeline.  
They are called by Data Factory pipelines (via Lookup / Stored Procedure activities) and by PySpark notebooks (via JDBC).

```
Pipeline/Notebook                Stored Procedure Called
─────────────────────────────────────────────────────────────────
pl_brz_ingest_sp / _pro     →   usp_ops_open_batch
                                usp_ops_close_batch
nb_brz_ingest_sp / _pro     →   usp_ops_log_run
nb_slv_* / nb_gld_*         →   usp_ops_get_slv_metadata
pl_ops_reconcile            →   usp_ops_get_recon_rules
nb_ops_reconcile            →   usp_ops_log_recon
pl_ctl_register_object      →   usp_ctl_register_object
```

---

## 1. `usp_ops_open_batch`

**Purpose:** Opens a new batch run record in `ctl_batch` with status `RUNNING`.  
Called by ingestion pipelines at the very start, before any table loads begin.

**Idempotent:** If the same `@batch_id` already exists, the procedure returns immediately without error. This makes retries safe.

**Retry detection:** Automatically looks up the most recent `FAILED` batch for the same pipeline and stores it as `retry_id` on the new record, so you can trace which run is retrying a previous failure.

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `@batch_id` | UNIQUEIDENTIFIER | required | Unique ID for this pipeline run (from ADF `pipeline().RunId`) |
| `@pipeline_name` | VARCHAR(200) | required | Name of the calling pipeline |
| `@trigger_type` | VARCHAR(20) | required | How the pipeline was triggered (`Manual`, `Schedule`, `Tumbling`) |
| `@start_ts` | DATETIME2(0) | required | Pipeline start timestamp (UTC) |
| `@load_group` | VARCHAR(200) | NULL | Load group name (e.g. `lg_d365_sp`) |
| `@correlation_id` | UNIQUEIDENTIFIER | NULL | Links bronze + silver + gold batches in one logical run |
| `@domain_code` | VARCHAR(10) | `'plt'` | Domain (`sp`, `pro`, `plt`) |
| `@layer` | VARCHAR(10) | `'brz'` | Layer (`brz`, `slv`, `gld`) |
| `@updated_by` | VARCHAR(128) | NULL | Defaults to `@pipeline_name` |

### Tables Touched
- **INSERT** → `ctl_batch`

### Example Call
```sql
EXEC [dbo].[usp_ops_open_batch]
    @batch_id       = '11111111-0000-0000-0000-000000000001',
    @pipeline_name  = 'pl_brz_ingest_sp',
    @trigger_type   = 'Schedule',
    @start_ts       = '2024-06-01 08:00:00',
    @load_group     = 'lg_d365_sp',
    @correlation_id = '22222222-0000-0000-0000-000000000001',
    @domain_code    = 'sp',
    @layer          = 'brz';
```

---

## 2. `usp_ops_close_batch`

**Purpose:** Closes a batch after all table loads are complete.  
Sets `ctl_batch.status` to `COMMITTED` if all tables succeeded, or `FAILED` with an error summary if any table failed or fewer tables than expected were logged.  
Raises a T-SQL error when the batch fails so the calling pipeline activity also fails (triggering ADF alerting).

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `@batch_id` | UNIQUEIDENTIFIER | required | The batch to close |
| `@expected_tables` | INT | NULL | Optional: expected number of logged tables. Fails if fewer were actually logged |
| `@updated_by` | VARCHAR(128) | `'pl_brz_ingest_d365'` | Audit field |

### Status Logic

| Condition | Resulting Status |
|-----------|-----------------|
| No failed tables, expected count met | `COMMITTED` |
| Any table has status `FAILED` | `FAILED` — error lists the failing table names |
| Fewer tables logged than `@expected_tables` | `FAILED` — error states count mismatch |

### Tables Touched
- **UPDATE** → `ctl_batch`

### Example Call
```sql
EXEC [dbo].[usp_ops_close_batch]
    @batch_id        = '11111111-0000-0000-0000-000000000001',
    @expected_tables = 15,
    @updated_by      = 'pl_brz_ingest_sp';
```

---

## 3. `usp_ops_log_run`

**Purpose:** Logs one table's load result into `ctl_run_log`. The most-called procedure in the system — invoked once per table per pipeline run.

Also handles two optional side effects:
- **Watermark advance:** When `@move_watermark = 1` and status is `SUCCEEDED`, upserts the new watermark into `ctl_watermark` so the next incremental run picks up from where this one left off.
- **Quarantine logging:** When DQ rules rejected rows, logs a breakdown by rule into `ctl_quarantine_log`.

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `@batch_id` | UNIQUEIDENTIFIER | required | The batch this table run belongs to |
| `@domain_code` | VARCHAR(10) | required | Domain (`sp`, `pro`) |
| `@object` | VARCHAR(200) | required | Table name (e.g. `purchtable`) |
| `@status` | VARCHAR(20) | required | `SUCCEEDED`, `FAILED`, `SKIPPED`, `QUARANTINED` |
| `@layer` | VARCHAR(10) | `'brz'` | Layer (`brz`, `slv`, `gld`) |
| `@rows_read` | BIGINT | NULL | Rows read from source |
| `@rows_written` | BIGINT | NULL | Rows written to target |
| `@watermark_from` | VARCHAR(19) | NULL | Start of the incremental window (`yyyy-MM-dd HH:mm:ss`) |
| `@watermark_to` | VARCHAR(19) | NULL | End of the incremental window |
| `@error_detail` | VARCHAR(MAX) | NULL | Error message if status is `FAILED` |
| `@move_watermark` | BIT | `0` | Set to `1` to advance the watermark on success |
| `@updated_by` | VARCHAR(128) | `'pl_brz_ingest_d365'` | Audit field |
| `@rows_quarantined` | BIGINT | NULL | Rows that failed DQ rules and were quarantined |
| `@quarantine_table` | VARCHAR(200) | NULL | Name of the quarantine Delta table |
| `@dq_failed` | NVARCHAR(MAX) | NULL | JSON object `{"rule_id": row_count, ...}` for quarantine breakdown |

### Tables Touched
- **INSERT** → `ctl_run_log`
- **INSERT** (conditional) → `ctl_quarantine_log`
- **UPSERT** (conditional) → `ctl_watermark`

### Example Call
```sql
EXEC [dbo].[usp_ops_log_run]
    @batch_id       = '11111111-0000-0000-0000-000000000001',
    @domain_code    = 'sp',
    @object         = 'purchtable',
    @status         = 'SUCCEEDED',
    @layer          = 'brz',
    @rows_read      = 1250,
    @rows_written   = 1248,
    @watermark_from = '2024-05-01 00:00:00',
    @watermark_to   = '2024-06-01 08:00:00',
    @move_watermark = 1,
    @updated_by     = 'nb_brz_ingest_sp';
```

---

## 4. `usp_ops_get_slv_metadata`

**Purpose:** Returns a single JSON column `[metadata]` containing everything a silver or gold notebook needs to process one target table: target definition, column mappings, input dependencies, DQ rules, and current watermark.

Called by pipelines (ADF Lookup activity) before invoking the silver/gold notebook. The notebook receives the JSON as a parameter.

**Error:** Throws `50002` if the target table is not registered in `ctl_target_object` for layer `slv`.

### Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `@domain_code` | VARCHAR(10) | Domain (`sp`, `pro`) |
| `@target_table` | VARCHAR(200) | Silver target table name (e.g. `slv_sp_claim`) |

### Returned JSON Structure

```json
{
  "target": {
    "load_pattern": "SCD2",
    "business_key": "source_key"
  },
  "columns": [
    { "source_column": "purchid", "target_column": "po_number", "data_type": "string" }
  ],
  "inputs": [
    { "input_table": "sp.brz_purchtable", "key_columns": "recid,dataareaid" }
  ],
  "dq_rules": [
    { "rule_id": "DQ_001", "rule_expression": "po_number IS NOT NULL", "severity": "ERROR", "is_active": true }
  ],
  "dq_generic": [
    { "rule_id": "DQ_NULL_KEY", "severity": "ERROR", "is_active": true }
  ],
  "watermark": {
    "value": "2024-06-01 08:00:00",
    "last_run_ts": "2024-06-01 10:00:00"
  }
}
```

### Tables Read
`ctl_target_object`, `ctl_column_mapping`, `ctl_object_dependency`, `ctl_source_registry`, `ctl_dq_rules`, `ctl_watermark`

### Example Call
```sql
EXEC [dbo].[usp_ops_get_slv_metadata]
    @domain_code  = 'sp',
    @target_table = 'slv_sp_claim';
```

---

## 5. `usp_ops_get_recon_rules`

**Purpose:** Returns the full set of reconciliation rules for a domain. Used by `nb_ops_reconcile` to know what to check and against which tables.

Generates two types of rules:
- **Implicit rules** — auto-generated for every active bronze table in `ctl_source_registry` that does not already have a custom rule. Covers `key_coverage` (Id + SinkModifiedOn match) and `row_count` (total row count match).
- **Configured rules** — explicit entries from `ctl_recon_rule` covering bronze, silver, and gold layers.

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `@domain_code` | VARCHAR(10) | required | Domain to reconcile (`sp`, `pro`) |
| `@mode` | VARCHAR(10) | `'day_end'` | `day_end` — uses watermark as cutoff; `per_run` — filters to tables loaded in this correlation run |
| `@correlation_id` | UNIQUEIDENTIFIER | NULL | Required when `@mode = 'per_run'`; links to `ctl_batch.correlation_id` |

### Returned Columns

| Column | Description |
|--------|-------------|
| `layer` | `brz`, `slv`, or `gld` |
| `rule_id` | Unique rule identifier (e.g. `RC_brz_purchtable_count`) |
| `source_table` | Landing / silver table to read from |
| `target_table` | Bronze / gold table to compare against |
| `measure` | `row_count` or `key_coverage` |
| `tolerance` | Acceptable mismatch threshold (0 = exact match required) |
| `source_key` | Key column(s) for source side |
| `target_key` | Key column(s) for target side |
| `source_filter` | Optional WHERE clause for source |
| `cutoff_ts` | Timestamp upper bound for the comparison window |
| `window_from` | Incremental window start (brz only, per_run mode) |
| `window_to` | Incremental window end (brz only, per_run mode) |

### Example Call
```sql
-- Day-end reconciliation for SP domain
EXEC [dbo].[usp_ops_get_recon_rules]
    @domain_code = 'sp',
    @mode        = 'day_end';

-- Per-run reconciliation scoped to one pipeline correlation
EXEC [dbo].[usp_ops_get_recon_rules]
    @domain_code    = 'sp',
    @mode           = 'per_run',
    @correlation_id = '22222222-0000-0000-0000-000000000001';
```

---

## 6. `usp_ops_log_recon`

**Purpose:** Writes reconciliation results into `ctl_recon_log` and returns a summary of any warnings. Called by `nb_ops_reconcile` after all recon checks are complete.

Accepts results as a JSON array (one object per rule checked) and bulk-inserts them in a single statement using `OPENJSON`. Returns `warn_count` and `warn_summary` so the calling notebook/pipeline can decide whether to alert.

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `@recon_run_id` | UNIQUEIDENTIFIER | required | Unique ID for this reconciliation run |
| `@mode` | VARCHAR(10) | required | `per_run` or `day_end` |
| `@domain_code` | VARCHAR(10) | required | Domain (`sp`, `pro`) |
| `@results` | NVARCHAR(MAX) | required | JSON array of rule results (see structure below) |
| `@updated_by` | VARCHAR(128) | `'nb_ops_reconcile'` | Audit field |

### Input JSON Structure (`@results`)

```json
[
  {
    "layer": "brz",
    "rule_id": "RC_brz_purchtable_count",
    "source_table": "purchtable",
    "target_table": "sp.brz_purchtable",
    "measure": "row_count",
    "tolerance": 0,
    "source_count": 1250,
    "target_count": 1250,
    "missing_in_target": 0,
    "missing_in_source": 0,
    "status": "RECON_OK",
    "message": null
  }
]
```

### Return Values

| Column | Description |
|--------|-------------|
| `warn_count` | Number of rules with status `RECON_WARN` |
| `warn_summary` | Comma-separated list of warning rule IDs (max 2000 chars) |

### Tables Touched
- **INSERT** → `ctl_recon_log`

### Example Call
```sql
EXEC [dbo].[usp_ops_log_recon]
    @recon_run_id = '33333333-0000-0000-0000-000000000001',
    @mode         = 'day_end',
    @domain_code  = 'sp',
    @results      = N'[{"layer":"brz","rule_id":"RC_brz_purchtable_count","source_table":"purchtable","target_table":"sp.brz_purchtable","measure":"row_count","tolerance":0,"source_count":1250,"target_count":1250,"missing_in_target":0,"missing_in_source":0,"status":"RECON_OK","message":null}]',
    @updated_by   = 'nb_ops_reconcile';
```

---

## 7. `usp_ctl_register_object`

**Purpose:** Registers or updates one object (bronze table, silver target, or gold target) across all relevant control tables in a single atomic transaction. This is the main configuration entry point — instead of manually inserting into multiple tables, you call this once.

By default runs in **dry-run mode** (`@dry_run = 1`): computes and returns all changes without applying them. Set `@dry_run = 0` to apply.

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `@domain_code` | VARCHAR(10) | required | `sp` or `pro` |
| `@layer` | VARCHAR(10) | required | `brz`, `slv`, or `gld` |
| `@object` | VARCHAR(200) | required | Object name (e.g. `purchtable` for brz, `slv_sp_claim` for slv) |
| `@config` | NVARCHAR(MAX) | NULL | JSON object with layer-specific settings (see below) |
| `@is_active` | VARCHAR(5) | NULL | `1`/`true` to activate, `0`/`false` to deactivate |
| `@dry_run` | BIT | `1` | `1` = show changes only; `0` = apply changes |
| `@updated_by` | VARCHAR(128) | `'usp_ctl_register_object'` | Audit field |

### Config Keys by Layer

**Bronze (`brz`):**
| Key | Description | Default |
|-----|-------------|---------|
| `source_system` | Source system name | `d365` |
| `load_type` | `incremental` or `full` | `incremental` |
| `change_tracking_column` | Column used as watermark | `SinkModifiedOn` |
| `key_columns` | Dedup key columns | `recid,dataareaid` |
| `overlap_minutes` | Overlap window to avoid missing late-arriving rows | `5` |
| `load_group` | Load group for parallel scheduling | `lg_d365_<domain>` |

**Silver (`slv`):**
| Key | Description | Default |
|-----|-------------|---------|
| `load_pattern` | `SCD1`, `SCD2`, or `APPEND` | `SCD2` |
| `business_key` | Natural key column(s) | `source_key` |
| `load_order` | Processing order within domain | auto |
| `inputs` | List of bronze input tables (required for new) | — |
| `parents` | List of silver tables this one depends on | — |
| `columns` | List of column mapping objects (required for new) | — |

**Gold (`gld`):**
| Key | Description | Default |
|-----|-------------|---------|
| `load_pattern` | `SCD1`, `SCD2`, or `APPEND` | `SCD1` |
| `business_key` | Natural key column(s) | required |
| `load_order` | Processing order | 2 (dim), 3 (fact) |
| `inputs` | List of silver/gold input tables (required for new) | — |

### Tables Touched

| Layer | Tables Modified |
|-------|----------------|
| `brz` | `ctl_source_registry` |
| `slv` / `gld` | `ctl_target_object`, `ctl_object_dependency`, `ctl_column_mapping` (slv only) |

### Return Value

Returns one row per change with columns:

| Column | Description |
|--------|-------------|
| `ctl_table` | Which control table was affected |
| `action` | `INSERT`, `UPDATE`, `ACTIVATE`, `DEACTIVATE`, `DELETE`, `NO_CHANGE`, `WARNING` |
| `item` | The specific field or object changed |
| `old_value` | Previous value (NULL for INSERT) |
| `new_value` | New value (NULL for DELETE) |
| `applied` | `1` if the change was written (`@dry_run = 0`), `0` otherwise |

### Error Codes

| Code | Meaning |
|------|---------|
| 50101 | domain_code must be `sp` or `pro` |
| 50102 | layer must be `brz`, `slv`, or `gld` |
| 50103 | object is required |
| 50104 | config must be a JSON object `{}` |
| 50105 | Unknown config key for the given layer |
| 50106 | is_active must be `true`, `false`, `1`, `0`, or empty |
| 50110 | Duplicate rows in ctl_source_registry — fix manually |
| 50112 | load_type must be `incremental` or `full` |
| 50113 | load_group not found in ctl_load_group |
| 50122 | load_pattern must be `SCD1`, `SCD2`, or `APPEND` |
| 50123 | business_key is required for a new gold target |
| 50124 | inputs is required for a new silver/gold target |
| 50125 | columns is required for a new silver target |
| 50132 | Silver inputs must follow naming `<domain>.brz_<table>` |
| 50133 | Silver parents must be existing silver targets in the same domain |
| 50134 | Gold inputs must be from `lh_slv_<domain>` or `lh_gld_<domain>` |
| 50135 | Circular dependency detected in silver parents |

### Example Calls

**Register a new bronze table (dry run first):**
```sql
-- Preview
EXEC [dbo].[usp_ctl_register_object]
    @domain_code = 'sp',
    @layer       = 'brz',
    @object      = 'purchtable',
    @config      = N'{"load_type":"incremental","key_columns":"recid,dataareaid","overlap_minutes":5}',
    @dry_run     = 1;

-- Apply
EXEC [dbo].[usp_ctl_register_object]
    @domain_code = 'sp',
    @layer       = 'brz',
    @object      = 'purchtable',
    @config      = N'{"load_type":"incremental","key_columns":"recid,dataareaid","overlap_minutes":5}',
    @dry_run     = 0;
```

**Register a new silver table:**
```sql
EXEC [dbo].[usp_ctl_register_object]
    @domain_code = 'sp',
    @layer       = 'slv',
    @object      = 'slv_sp_claim',
    @config      = N'{
        "load_pattern": "SCD2",
        "business_key": "source_key",
        "inputs": ["sp.brz_caaspclaim", "sp.brz_purchtable"],
        "columns": [
            {"source_column": "recid",   "target_column": "source_key",  "data_type": "bigint"},
            {"source_column": "purchid", "target_column": "po_number",   "data_type": "string"},
            {"source_column": "caaspstateid", "target_column": "state_id", "data_type": "string"}
        ]
    }',
    @dry_run     = 0;
```

**Deactivate a bronze table:**
```sql
EXEC [dbo].[usp_ctl_register_object]
    @domain_code = 'sp',
    @layer       = 'brz',
    @object      = 'purchtable',
    @is_active   = '0',
    @dry_run     = 0;
```

---

## Pipeline Integration Summary

```
pl_brz_ingest_sp / pl_brz_ingest_pro
├── Stored Procedure → usp_ops_open_batch        (start of pipeline)
├── ForEach table:
│   └── Notebook (nb_brz_ingest_sp/pro)
│       └── JDBC → usp_ops_log_run               (after each table)
└── Stored Procedure → usp_ops_close_batch       (end of pipeline)

pl_slv_* / pl_gld_*
└── Lookup → usp_ops_get_slv_metadata            (before notebook)

pl_ops_reconcile
├── Lookup     → usp_ops_get_recon_rules         (get rules)
└── Notebook (nb_ops_reconcile)
    └── JDBC   → usp_ops_log_recon               (after checks)

pl_ctl_register_object
└── Lookup → usp_ctl_register_object             (register/update objects)
```
