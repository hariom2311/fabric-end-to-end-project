# Pipeline Queries & Expressions Reference

**Pipelines covered:** `pl_orchestrate_sp` · `pl_brz_ingest_sp`  
**Database:** `sqldb_plt`  
**Purpose:** Copy-paste reference for every SQL query, stored procedure call, and ADF expression used in these two pipelines.

---

## Table of Contents

1. [pl_orchestrate_sp — Overview](#1-pl_orchestrate_sp--overview)
2. [pl_orchestrate_sp — Activity: lkp_running_guard](#2-activity-lkp_running_guard)
3. [pl_orchestrate_sp — Activity: if_no_run_in_progress](#3-activity-if_no_run_in_progress)
4. [pl_orchestrate_sp — Activity: get_recon_rules](#4-activity-get_recon_rules)
5. [pl_orchestrate_sp — Activity: run_recon (notebook params)](#5-activity-run_recon)
6. [pl_orchestrate_sp — Activity: log_recon](#6-activity-log_recon)
7. [pl_brz_ingest_sp — Overview](#7-pl_brz_ingest_sp--overview)
8. [pl_brz_ingest_sp — Activity: lkp_ctl_tables](#8-activity-lkp_ctl_tables)
9. [pl_brz_ingest_sp — Activity: usp_open_batch](#9-activity-usp_open_batch)
10. [pl_brz_ingest_sp — Activity: fe_tables → brz_ingest (notebook params)](#10-activity-fe_tables--brz_ingest)
11. [pl_brz_ingest_sp — Activity: fe_tables → usp_log_success](#11-activity-fe_tables--usp_log_success)
12. [pl_brz_ingest_sp — Activity: fe_tables → usp_log_failure](#12-activity-fe_tables--usp_log_failure)
13. [pl_brz_ingest_sp — Activity: usp_close_batch](#13-activity-usp_close_batch)
14. [Library Variables Reference](#14-library-variables-reference)
15. [Pipeline Parameters Reference](#15-pipeline-parameters-reference)
16. [End-to-End Flow Diagram](#16-end-to-end-flow-diagram)

---

## 1. `pl_orchestrate_sp` — Overview

Top-level orchestration pipeline for the **Service Provider** domain.  
Runs the full medallion stack in sequence: Bronze → Silver → Gold → Reconciliation.  
Skips everything if another SP run is still in progress.

**Pipeline parameter:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `dry_run` | bool | `false` | Passes through to all child pipelines; no data is written when `true` |

**Activity execution order:**

```
lkp_running_guard
└── if_no_run_in_progress  (condition: running_batches == 0)
    ├── run_bronze          → invokes pl_brz_ingest_sp
    ├── run_silver          → invokes pl_slv_transform_sp   (after bronze)
    ├── run_gold            → invokes pl_gld_transform_sp   (after silver)
    ├── get_recon_rules     → usp_ops_get_recon_rules       (after gold)
    ├── run_recon           → nb_ops_reconcile              (after rules)
    └── log_recon           → usp_ops_log_recon             (after recon)
```

---

## 2. Activity: `lkp_running_guard`

**Type:** Lookup  
**Purpose:** Checks whether any SP batch (any layer) is still `RUNNING` within the last 2 hours.  
If the count > 0 the `if_no_run_in_progress` condition evaluates to false and the entire pipeline body is skipped, preventing overlapping runs.

### SQL Query

```sql
SELECT COUNT(*) AS running_batches
FROM dbo.ctl_batch
WHERE domain_code = 'sp'
  AND status = 'RUNNING'
  AND start_ts > DATEADD(HOUR, -2, SYSUTCDATETIME())
```

**Returns:** Single row with column `running_batches` (integer).

**Settings:**
- `firstRowOnly`: true
- `queryTimeout`: 2 hours
- Database: `sqldb_plt` (via `sqldb_plt_connection_id`)

---

## 3. Activity: `if_no_run_in_progress`

**Type:** IfCondition  
**Purpose:** Gates the entire pipeline body. If a run is already in progress, all inner activities are skipped silently.

### Condition Expression

```
@equals(activity('lkp_running_guard').output.firstRow.running_batches, 0)
```

**True branch:** runs `run_bronze` → `run_silver` → `run_gold` → `get_recon_rules` → `run_recon` → `log_recon`  
**False branch:** empty — pipeline exits cleanly with no error.

### Child Pipeline Invocations (inside True branch)

**run_bronze** — invokes `pl_brz_ingest_sp`:
```
pipelineId:  @pipeline().libraryVariables.brz_ingest_sp_pipeline_id
workspaceId: @pipeline().libraryVariables.plt_data_workspace_id

Parameters:
  correlation_id: @pipeline().RunId
  dry_run:        @pipeline().parameters.dry_run

timeout: 1 hour  |  retry: 2  |  retryInterval: 60s
```

**run_silver** — invokes `pl_slv_transform_sp` (depends on `run_bronze` Succeeded):
```
pipelineId:  @pipeline().libraryVariables.slv_transform_sp_pipeline_id
workspaceId: @pipeline().libraryVariables.sp_data_workspace_id

Parameters:
  correlation_id: @pipeline().RunId
  dry_run:        @pipeline().parameters.dry_run

timeout: 4 hours  |  retry: 2  |  retryInterval: 60s
```

**run_gold** — invokes `pl_gld_transform_sp` (depends on `run_silver` Succeeded):
```
pipelineId:  @pipeline().libraryVariables.gld_transform_sp_pipeline_id
workspaceId: @pipeline().libraryVariables.sp_data_workspace_id

Parameters:
  correlation_id: @pipeline().RunId
  dry_run:        @pipeline().parameters.dry_run

timeout: 4 hours  |  retry: 2  |  retryInterval: 60s
```

---

## 4. Activity: `get_recon_rules`

**Type:** Lookup (Stored Procedure)  
**Depends on:** `run_gold` Succeeded  
**Purpose:** Fetches reconciliation rules for the SP domain scoped to this pipeline run (`per_run` mode uses `correlation_id` to filter only tables touched in this execution).

### Stored Procedure Call

```sql
EXEC [dbo].[usp_ops_get_recon_rules]
    @domain_code    = 'sp',
    @mode           = 'per_run',
    @correlation_id = '<@pipeline().RunId>'
```

### ADF Expression Form

```json
"sqlReaderStoredProcedureName": "[dbo].[usp_ops_get_recon_rules]",
"storedProcedureParameters": {
  "domain_code":    { "type": "String",  "value": "sp" },
  "mode":           { "type": "String",  "value": "per_run" },
  "correlation_id": { "type": "String",  "value": "@pipeline().RunId" }
}
```

**Settings:**
- `firstRowOnly`: false (returns multiple rows — one rule per recon check)
- `queryTimeout`: 30 minutes

---

## 5. Activity: `run_recon`

**Type:** TridentNotebook  
**Depends on:** `get_recon_rules` Succeeded  
**Notebook:** `nb_ops_reconcile` (resolved from `nb_ops_reconcile_id` library variable)  
**Purpose:** Runs all reconciliation checks. Returns one result object per rule as JSON in `exitValue`. Writes no data to any table.

### Notebook Parameters

| Parameter | ADF Expression | Type |
|-----------|---------------|------|
| `mode` | `"per_run"` | string |
| `domain_code` | `"sp"` | string |
| `correlation_id` | `@pipeline().RunId` | string |
| `rules` | `@string(activity('get_recon_rules').output.value)` | string |
| `plt_workspace_id` | `@pipeline().libraryVariables.plt_data_workspace_id` | string |
| `landing_lakehouse_id` | `@pipeline().libraryVariables.landing_lakehouse_id` | string |
| `bronze_lakehouse_id` | `@pipeline().libraryVariables.bronze_lakehouse_id` | string |
| `domain_workspace_id` | `@pipeline().libraryVariables.sp_data_workspace_id` | string |

**Settings:**
- `timeout`: 2 hours
- `retry`: 0

### Notebook Exit Value Structure (returned JSON)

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

---

## 6. Activity: `log_recon`

**Type:** Lookup (Stored Procedure)  
**Depends on:** `run_recon` Succeeded  
**Purpose:** Writes the reconciliation results into `ctl_recon_log`. Returns `warn_count` and `warn_summary` (future: an IfCondition on `warn_count > 0` can trigger alerts).

### Stored Procedure Call

```sql
EXEC [dbo].[usp_ops_log_recon]
    @recon_run_id = '<@pipeline().RunId>',
    @mode         = 'per_run',
    @domain_code  = 'sp',
    @results      = '<@activity(''run_recon'').output.result.exitValue>',
    @updated_by   = 'pl_orchestrate_sp'
```

### ADF Expression Form

```json
"sqlReaderStoredProcedureName": "[dbo].[usp_ops_log_recon]",
"storedProcedureParameters": {
  "recon_run_id": { "type": "String", "value": "@pipeline().RunId" },
  "mode":         { "type": "String", "value": "per_run" },
  "domain_code":  { "type": "String", "value": "sp" },
  "results":      { "type": "String", "value": "@activity('run_recon').output.result.exitValue" },
  "updated_by":   { "type": "String", "value": "pl_orchestrate_sp" }
}
```

**Returns:** Single row with `warn_count` (int) and `warn_summary` (string).

---

## 7. `pl_brz_ingest_sp` — Overview

Ingests all active SP landing tables into bronze in parallel (up to 4 at a time).  
Called by `pl_orchestrate_sp → run_bronze`, or directly for standalone bronze runs.

**Pipeline parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `correlation_id` | string | _(empty)_ | Links this bronze run to an orchestration run. When empty, defaults to `pipeline().RunId` |
| `dry_run` | bool | `false` | When `true`, watermarks are not advanced and no data is written |

**Activity execution order:**

```
lkp_ctl_tables
└── usp_open_batch
    └── fe_tables  (ForEach, parallel, batchCount=4)
        ├── brz_ingest        → nb_brz_ingest_sp    (notebook)
        ├── usp_log_success   → usp_ops_log_run     (on brz_ingest Succeeded)
        └── usp_log_failure   → usp_ops_log_run     (on brz_ingest Failed)
    └── usp_close_batch       → usp_ops_close_batch (after ForEach Completed)
```

---

## 8. Activity: `lkp_ctl_tables`

**Type:** Lookup  
**Purpose:** Reads all active SP source tables from `ctl_source_registry` together with their current bronze watermark from `ctl_watermark`. The result list drives the ForEach loop.

### SQL Query

```sql
SELECT
    r.source_system,
    r.source_object,
    r.target_bronze_table,
    r.load_type,
    ISNULL(r.change_tracking_column, '') AS change_tracking_column,
    r.overlap_minutes,
    r.load_group,
    r.domain_code,
    ISNULL(CONVERT(VARCHAR(19), w.watermark_value, 120), '') AS from_ts
FROM dbo.ctl_source_registry r
LEFT JOIN dbo.ctl_watermark w
    ON  w.domain_code = r.domain_code
    AND w.object      = r.source_object
    AND w.layer       = 'brz'
WHERE r.is_active   = 1
  AND r.domain_code = 'sp'
ORDER BY
    r.load_group,
    r.source_object;
```

**Key columns returned per row:**

| Column | Description |
|--------|-------------|
| `source_system` | Source system (e.g. `d365`) |
| `source_object` | Landing table name (e.g. `purchtable`) |
| `target_bronze_table` | Target bronze table (e.g. `sp.brz_purchtable`) |
| `load_type` | `incremental` or `full` |
| `change_tracking_column` | Watermark column (e.g. `SinkModifiedOn`), empty string if full load |
| `overlap_minutes` | Minutes of overlap to avoid missing late rows |
| `load_group` | Load group for ordering |
| `domain_code` | `sp` |
| `from_ts` | Last committed watermark (`yyyy-MM-dd HH:mm:ss`), empty string if first run |

**Settings:**
- `firstRowOnly`: false
- `queryTimeout`: 2 hours

---

## 9. Activity: `usp_open_batch`

**Type:** SqlServerStoredProcedure  
**Depends on:** `lkp_ctl_tables` Succeeded  
**Purpose:** Creates a `RUNNING` record in `ctl_batch` for this pipeline run.

### Stored Procedure Call

```sql
EXEC [dbo].[usp_ops_open_batch]
    @batch_id       = '<@pipeline().RunId>',
    @correlation_id = '<if empty correlation_id param → RunId, else correlation_id param>',
    @pipeline_name  = 'pl_brz_ingest_sp',
    @load_group     = 'lg_brz_sp',
    @trigger_type   = '<ORCHESTRATED | MANUAL | SCHEDULE>',
    @start_ts       = '<formatted TriggerTime>',
    @domain_code    = 'sp'
```

### ADF Expression Form

```json
"storedProcedureName": "[dbo].[usp_ops_open_batch]",
"storedProcedureParameters": {
  "batch_id": {
    "type": "Guid",
    "value": "@pipeline().RunId"
  },
  "correlation_id": {
    "type": "Guid",
    "value": "@if(empty(pipeline().parameters.correlation_id), pipeline().RunId, pipeline().parameters.correlation_id)"
  },
  "pipeline_name": {
    "type": "String",
    "value": "pl_brz_ingest_sp"
  },
  "load_group": {
    "type": "String",
    "value": "lg_brz_sp"
  },
  "trigger_type": {
    "type": "String",
    "value": "@if(not(empty(pipeline().parameters.correlation_id)), 'ORCHESTRATED', if(equals(pipeline().TriggerType, 'Manual'), 'MANUAL', if(equals(pipeline().TriggerType, 'PipelineActivity'), 'ORCHESTRATED', 'SCHEDULE')))"
  },
  "start_ts": {
    "type": "DateTime",
    "value": "@formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd HH:mm:ss')"
  },
  "domain_code": {
    "type": "String",
    "value": "sp"
  }
}
```

### trigger_type Logic Explained

| Condition | Result |
|-----------|--------|
| `correlation_id` parameter is not empty | `ORCHESTRATED` (called by pl_orchestrate_sp) |
| `TriggerType` = `Manual` | `MANUAL` (run manually from Fabric UI) |
| `TriggerType` = `PipelineActivity` | `ORCHESTRATED` |
| Anything else | `SCHEDULE` (triggered by a schedule) |

---

## 10. Activity: `fe_tables` → `brz_ingest`

**Type:** ForEach → TridentNotebook  
**ForEach settings:** `isSequential: false`, `batchCount: 4` (up to 4 tables processed in parallel)  
**Items expression:** `@activity('lkp_ctl_tables').output.value`  
**Notebook:** `nb_brz_ingest_sp` (resolved from `nb_brz_ingest_sp_id` library variable)  
**Purpose:** For each source table, runs the bronze ingest notebook that reads the landing Delta table in the watermark window and appends new/changed rows to the bronze Delta table.

### Notebook Parameters

| Parameter | ADF Expression | Type | Description |
|-----------|---------------|------|-------------|
| `source_system` | `@item().source_system` | string | Source system identifier |
| `source_object` | `@item().source_object` | string | Landing table name |
| `target_table` | `@item().target_bronze_table` | string | Bronze target table |
| `load_type` | `@item().load_type` | string | `incremental` or `full` |
| `change_tracking_column` | `@item().change_tracking_column` | string | Watermark column, empty for full |
| `overlap_minutes` | `@item().overlap_minutes` | int | Overlap window in minutes |
| `from_ts` | `@item().from_ts` | string | Watermark start timestamp |
| `batch_id` | `@pipeline().RunId` | string | Batch identifier |
| `correlation_id` | `@if(empty(pipeline().parameters.correlation_id), pipeline().RunId, pipeline().parameters.correlation_id)` | string | Correlation across layers |
| `batch_start_ts` | `@formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd HH:mm:ss')` | string | Pipeline trigger time |
| `dry_run` | `@pipeline().parameters.dry_run` | bool | No writes when true |
| `workspace_id` | `@pipeline().libraryVariables.plt_data_workspace_id` | string | Platform workspace |
| `landing_lakehouse_id` | `@pipeline().libraryVariables.landing_lakehouse_id` | string | Landing lakehouse |
| `bronze_lakehouse_id` | `@pipeline().libraryVariables.bronze_lakehouse_id` | string | Bronze lakehouse |

**Settings:**
- `timeout`: 12 hours
- `retry`: 1
- `retryIntervalInSeconds`: 30

### Notebook Exit Value Structure (returned JSON)

```json
{
  "rows_read":       1250,
  "rows_written":    1248,
  "watermark_from":  "2024-05-01 00:00:00",
  "watermark_to":    "2024-06-01 08:00:00"
}
```

---

## 11. Activity: `fe_tables` → `usp_log_success`

**Type:** SqlServerStoredProcedure  
**Depends on:** `brz_ingest` **Succeeded**  
**Purpose:** Logs the successful table run with row counts and watermark window into `ctl_run_log`. Advances the bronze watermark in `ctl_watermark` (unless `dry_run = true`).

### Stored Procedure Call

```sql
EXEC [dbo].[usp_ops_log_run]
    @batch_id       = '<@pipeline().RunId>',
    @domain_code    = '<@item().domain_code>',
    @object         = '<@item().source_object>',
    @status         = 'SUCCEEDED',
    @rows_read      = <notebook exitValue.rows_read>,
    @rows_written   = <notebook exitValue.rows_written>,
    @watermark_from = '<notebook exitValue.watermark_from>',
    @watermark_to   = '<notebook exitValue.watermark_to>',
    @move_watermark = <NOT dry_run>,
    @updated_by     = 'pl_brz_ingest_sp'
```

### ADF Expression Form

```json
"storedProcedureName": "[dbo].[usp_ops_log_run]",
"storedProcedureParameters": {
  "batch_id": {
    "type": "Guid",
    "value": "@pipeline().RunId"
  },
  "domain_code": {
    "type": "String",
    "value": "@item().domain_code"
  },
  "object": {
    "type": "String",
    "value": "@item().source_object"
  },
  "status": {
    "type": "String",
    "value": "SUCCEEDED"
  },
  "rows_read": {
    "type": "Int64",
    "value": "@json(activity('brz_ingest').output.result.exitValue).rows_read"
  },
  "rows_written": {
    "type": "Int64",
    "value": "@json(activity('brz_ingest').output.result.exitValue).rows_written"
  },
  "watermark_from": {
    "type": "String",
    "value": "@coalesce(json(activity('brz_ingest').output.result.exitValue).watermark_from, '')"
  },
  "watermark_to": {
    "type": "String",
    "value": "@coalesce(json(activity('brz_ingest').output.result.exitValue).watermark_to, '')"
  },
  "move_watermark": {
    "type": "Boolean",
    "value": "@not(pipeline().parameters.dry_run)"
  },
  "updated_by": {
    "type": "String",
    "value": "pl_brz_ingest_sp"
  }
}
```

**Note on `move_watermark`:** `@not(pipeline().parameters.dry_run)` evaluates to `true` on a real run and `false` on a dry run, so the watermark only advances when real data was written.

---

## 12. Activity: `fe_tables` → `usp_log_failure`

**Type:** SqlServerStoredProcedure  
**Depends on:** `brz_ingest` **Failed**  
**Purpose:** Logs the failed table run into `ctl_run_log` with the notebook error message. Does not advance the watermark. `usp_ops_close_batch` will later detect this `FAILED` row and mark the whole batch as `FAILED`.

### Stored Procedure Call

```sql
EXEC [dbo].[usp_ops_log_run]
    @batch_id       = '<@pipeline().RunId>',
    @domain_code    = '<@item().domain_code>',
    @object         = '<@item().source_object>',
    @status         = 'FAILED',
    @rows_written   = 0,
    @watermark_from = '<@item().from_ts>',
    @error_detail   = '<notebook error message or "notebook failed">',
    @updated_by     = 'pl_brz_ingest_sp'
```

### ADF Expression Form

```json
"storedProcedureName": "[dbo].[usp_ops_log_run]",
"storedProcedureParameters": {
  "batch_id": {
    "type": "Guid",
    "value": "@pipeline().RunId"
  },
  "domain_code": {
    "type": "String",
    "value": "@item().domain_code"
  },
  "object": {
    "type": "String",
    "value": "@item().source_object"
  },
  "status": {
    "type": "String",
    "value": "FAILED"
  },
  "rows_written": {
    "type": "Int64",
    "value": 0
  },
  "watermark_from": {
    "type": "String",
    "value": "@item().from_ts"
  },
  "error_detail": {
    "type": "String",
    "value": "@coalesce(activity('brz_ingest').error.message, 'notebook failed')"
  },
  "updated_by": {
    "type": "String",
    "value": "pl_brz_ingest_sp"
  }
}
```

---

## 13. Activity: `usp_close_batch`

**Type:** SqlServerStoredProcedure  
**Depends on:** `fe_tables` **Completed** (runs regardless of whether individual tables succeeded or failed)  
**Purpose:** Finalises the batch. Sets `ctl_batch.status` to `COMMITTED` if all expected tables were logged and none failed. Sets it to `FAILED` (and throws an error) if any table failed or fewer tables were logged than expected.

### Stored Procedure Call

```sql
EXEC [dbo].[usp_ops_close_batch]
    @batch_id        = '<@pipeline().RunId>',
    @expected_tables = <count of rows from lkp_ctl_tables>,
    @updated_by      = 'pl_brz_ingest_sp'
```

### ADF Expression Form

```json
"storedProcedureName": "[dbo].[usp_ops_close_batch]",
"storedProcedureParameters": {
  "batch_id": {
    "type": "Guid",
    "value": "@pipeline().RunId"
  },
  "expected_tables": {
    "type": "Int32",
    "value": "@activity('lkp_ctl_tables').output.count"
  },
  "updated_by": {
    "type": "String",
    "value": "pl_brz_ingest_sp"
  }
}
```

**How `expected_tables` works:** `lkp_ctl_tables.output.count` is the number of rows the Lookup returned (i.e. the number of active SP source tables). If the ForEach only logged 13 of 15 tables (2 silently skipped), the SP detects the mismatch and fails the batch.

---

## 14. Library Variables Reference

Both pipelines resolve runtime IDs from the **`var_lib_plt`** variable library. These values must be set in the library before the pipelines can run.

| Variable Name | Used In | Description |
|---------------|---------|-------------|
| `plt_data_workspace_id` | both | Workspace GUID for the platform workspace (sqldb_plt, lh_landing, lh_brz live here) |
| `sp_data_workspace_id` | orchestrate | Workspace GUID for the SP domain workspace (lh_slv_sp, lh_gld_sp live here) |
| `sqldb_plt_id` | both | Artifact ID of `sqldb_plt` SQL database |
| `sqldb_plt_connection_id` | both | Connection ID for `sqldb_plt` |
| `sqldb_plt_logical_id` | bronze | Logical ID of `sqldb_plt` (used for SP call connection) |
| `landing_lakehouse_id` | both | Artifact ID of the landing lakehouse |
| `bronze_lakehouse_id` | both | Artifact ID of the bronze lakehouse |
| `nb_brz_ingest_sp_id` | bronze | Notebook artifact ID for `nb_brz_ingest_sp` |
| `nb_ops_reconcile_id` | orchestrate | Notebook artifact ID for `nb_ops_reconcile` |
| `brz_ingest_sp_pipeline_id` | orchestrate | Pipeline artifact ID for `pl_brz_ingest_sp` |
| `slv_transform_sp_pipeline_id` | orchestrate | Pipeline artifact ID for `pl_slv_transform_sp` |
| `gld_transform_sp_pipeline_id` | orchestrate | Pipeline artifact ID for `pl_gld_transform_sp` |
| `fabric_invoke_connection_id` | orchestrate | Connection ID used for InvokePipeline activities |

---

## 15. Pipeline Parameters Reference

### pl_orchestrate_sp

| Parameter | Type | Default | Notes |
|-----------|------|---------|-------|
| `dry_run` | bool | `false` | Passes through to all child pipelines; set `true` to test without writing |

### pl_brz_ingest_sp

| Parameter | Type | Default | Notes |
|-----------|------|---------|-------|
| `correlation_id` | string | _(empty)_ | When called by orchestrator, receives `@pipeline().RunId` of `pl_orchestrate_sp`. When empty, defaults to its own `RunId` |
| `dry_run` | bool | `false` | When `true`: notebook still runs but watermarks are not advanced (`move_watermark = false`) |

---

## 16. End-to-End Flow Diagram

```
pl_orchestrate_sp  (dry_run=false)
│
├─ [SQL] lkp_running_guard
│   SELECT COUNT(*) AS running_batches
│   FROM dbo.ctl_batch
│   WHERE domain_code = 'sp' AND status = 'RUNNING'
│     AND start_ts > DATEADD(HOUR, -2, SYSUTCDATETIME())
│
├─ [IF] running_batches == 0  →  proceed
│
│   ├─ [INVOKE] run_bronze  →  pl_brz_ingest_sp
│   │   │
│   │   ├─ [SQL] lkp_ctl_tables
│   │   │   SELECT source_object, target_bronze_table, load_type,
│   │   │          change_tracking_column, overlap_minutes,
│   │   │          from_ts (from ctl_watermark)
│   │   │   FROM ctl_source_registry r
│   │   │   LEFT JOIN ctl_watermark w ON ...
│   │   │   WHERE r.is_active = 1 AND r.domain_code = 'sp'
│   │   │
│   │   ├─ [SP] usp_open_batch
│   │   │   EXEC usp_ops_open_batch @batch_id=RunId, @domain_code='sp',
│   │   │        @pipeline_name='pl_brz_ingest_sp', @trigger_type=...
│   │   │
│   │   ├─ [FOREACH x4 parallel] fe_tables
│   │   │   │
│   │   │   ├─ [NB] brz_ingest  →  nb_brz_ingest_sp
│   │   │   │   params: source_object, target_table, load_type,
│   │   │   │           from_ts, batch_id, dry_run, lakehouse IDs ...
│   │   │   │   returns: { rows_read, rows_written, watermark_from, watermark_to }
│   │   │   │
│   │   │   ├─ [SP on SUCCESS] usp_log_success
│   │   │   │   EXEC usp_ops_log_run @status='SUCCEEDED',
│   │   │   │        @rows_read=exitValue.rows_read,
│   │   │   │        @watermark_to=exitValue.watermark_to,
│   │   │   │        @move_watermark=NOT(dry_run)
│   │   │   │
│   │   │   └─ [SP on FAILURE] usp_log_failure
│   │   │       EXEC usp_ops_log_run @status='FAILED',
│   │   │            @error_detail=brz_ingest.error.message
│   │   │
│   │   └─ [SP] usp_close_batch
│   │       EXEC usp_ops_close_batch @batch_id=RunId,
│   │            @expected_tables=lkp_ctl_tables.output.count
│   │       → ctl_batch.status = COMMITTED or FAILED
│   │
│   ├─ [INVOKE] run_silver  →  pl_slv_transform_sp
│   │
│   ├─ [INVOKE] run_gold    →  pl_gld_transform_sp
│   │
│   ├─ [SP] get_recon_rules
│   │   EXEC usp_ops_get_recon_rules
│   │        @domain_code='sp', @mode='per_run',
│   │        @correlation_id=RunId
│   │
│   ├─ [NB] run_recon  →  nb_ops_reconcile
│   │   params: mode='per_run', domain_code='sp',
│   │           correlation_id=RunId, rules=get_recon_rules.output.value
│   │   returns: JSON array of rule results
│   │
│   └─ [SP] log_recon
│       EXEC usp_ops_log_recon
│            @recon_run_id=RunId, @mode='per_run',
│            @domain_code='sp',
│            @results=run_recon.output.result.exitValue
│       returns: { warn_count, warn_summary }
│
└─ [IF false]  →  skip all  (another run is in progress)
```
