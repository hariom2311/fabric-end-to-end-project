# nb_brz_ingest_sp — Reference

**Notebook:** `nb_brz_ingest_sp`  
**Lakehouse written:** `lh_brz_plt`, schema `sp`  
**Called by:** `pl_brz_ingest_sp` → `fe_tables` ForEach (once per active SP table)

---

## What It Does

Reads **one landing table** in a time-window and appends new/changed rows to its bronze counterpart.

```
Landing (lh_landing_d365)          Bronze (lh_brz_plt, schema sp)
─────────────────────────          ──────────────────────────────
sp/<source_object>          →      sp/brz_<source_object>
  SinkModifiedOn > from_ts                 append only
  SinkModifiedOn ≤ to_ts                   + 4 lineage columns
```

---

## Parameters

| Parameter | Type | Source | Description |
|-----------|------|--------|-------------|
| `source_system` | string | `ctl_source_registry.source_system` | e.g. `d365` |
| `source_object` | string | `ctl_source_registry.source_object` | Landing table name, e.g. `vendtable` |
| `target_table` | string | `ctl_source_registry.target_bronze_table` | e.g. `sp.brz_vendtable` |
| `load_type` | string | `ctl_source_registry.load_type` | `incremental` or `full` |
| `change_tracking_column` | string | `ctl_source_registry.change_tracking_column` | Watermark column; defaults to `SinkModifiedOn` if empty |
| `overlap_minutes` | int | `ctl_source_registry.overlap_minutes` | Re-read window overlap to catch late rows; default `5` |
| `from_ts` | string | `ctl_watermark.watermark_value` | Start of read window (`yyyy-MM-dd HH:mm:ss` UTC); empty on first run |
| `to_ts` | string | — | End of read window; empty = newest `SinkModifiedOn` cut to whole seconds |
| `batch_id` | string | `pipeline().RunId` | Links to `ctl_batch` row |
| `batch_start_ts` | string | `pipeline().TriggerTime` | `ctl_batch.start_ts` |
| `correlation_id` | string | `pipeline().RunId` of `pl_orchestrate_sp` | Cross-layer traceability |
| `workspace_id` | string | `var_lib_plt.plt_data_workspace_id` | OneLake workspace GUID |
| `landing_lakehouse_id` | string | `var_lib_plt.landing_lakehouse_id` | Landing lakehouse GUID |
| `bronze_lakehouse_id` | string | `var_lib_plt.bronze_lakehouse_id` | Bronze lakehouse GUID |
| `landing_schema` | string | — | Set to `dbo` if the landing lakehouse uses schemas; leave empty otherwise |
| `dry_run` | bool | `pipeline().parameters.dry_run` | `True`: read and count only, write nothing |

---

## Exit Value (returned to pipeline)

```json
{
  "status":         "SUCCEEDED",
  "rows_read":      1250,
  "rows_written":   1248,
  "target":         "sp.brz_vendtable",
  "domain_code":    "sp",
  "object":         "vendtable",
  "layer":          "brz",
  "batch_id":       "<pipeline RunId>",
  "watermark_from": "2024-05-01 00:00:00",
  "watermark_to":   "2024-06-01 08:00:00"
}
```

The pipeline reads `rows_read`, `rows_written`, `watermark_from`, `watermark_to` from this JSON
and passes them to `usp_ops_log_run`.

---

## Lineage Columns Added to Every Bronze Row

| Column | Value | Description |
|--------|-------|-------------|
| `source_system` | `d365` | Source system identifier |
| `batch_id` | `pipeline().RunId` | Links row to `ctl_batch` |
| `correlation_id` | orchestrator `RunId` | Cross-layer trace (same value in brz/slv/gld) |
| `lh_ingested_ts` | `batch_start_ts` | Set once at pipeline trigger time, never changes |

---

## Activate Tables in `ctl_source_registry`

The pipeline's `lkp_ctl_tables` Lookup reads only rows where `is_active = 1`. Run the SQL below
in `sqldb_plt` to activate the tables that exist in the landing lakehouse.

### Common tables (shared by SP and PRO domains)

These tables appear in **both** `sp` and `pro` rows in `ctl_source_registry`. The SP bronze
pipeline picks up the `domain_code = 'sp'` rows.

```sql
-- Activate shared tables for SP domain
UPDATE [dbo].[ctl_source_registry]
SET    is_active  = 1,
       updated_by = 'platform_admin'
WHERE  domain_code  = 'sp'
  AND  source_object IN (
    'caamateriallist',
    'caamateriallistline',
    'contactperson',
    'dirpartytable',
    'dirperson',
    'dirpersonname',
    'ecoresproducttranslation',
    'inventtable',
    'logisticsaddressstate',
    'logisticselectronicaddress',
    'logisticspostaladdress'
  );
```

### SP Batch 1 tables

Tables inserted by `nb_insert_sample_data_sp_1`:
`caaactivityreportsubmission`, `caaserviceactivity`, `caaserviceactivitystate`,
`caaspclaim`, `caaspclaimline`, `caaspcommunity`, `caaspfacilitymaterial`

```sql
-- Activate SP Batch 1 tables
UPDATE [dbo].[ctl_source_registry]
SET    is_active  = 1,
       updated_by = 'platform_admin'
WHERE  domain_code  = 'sp'
  AND  source_object IN (
    'caaactivityreportsubmission',
    'caaserviceactivity',
    'caaserviceactivitystate',
    'caaspclaim',
    'caaspclaimline',
    'caaspcommunity',
    'caaspfacilitymaterial'
  );
```

### SP Batch 2 tables

Tables inserted by `nb_insert_sample_data_sp_2`:
`caasppricingrule`, `caasproute`, `caasptransactiontype`, `caasptruck`, `caastateoperating`

```sql
-- Activate SP Batch 2 tables
UPDATE [dbo].[ctl_source_registry]
SET    is_active  = 1,
       updated_by = 'platform_admin'
WHERE  domain_code  = 'sp'
  AND  source_object IN (
    'caasppricingrule',
    'caasproute',
    'caasptransactiontype',
    'caasptruck',
    'caastateoperating'
  );
```

### SP Batch 3 tables

Tables inserted by `nb_insert_sample_data_sp_3`:
`docuref`, `docutype`, `docuvalue`, `ecorescategory`

```sql
-- Activate SP Batch 3 tables
UPDATE [dbo].[ctl_source_registry]
SET    is_active  = 1,
       updated_by = 'platform_admin'
WHERE  domain_code  = 'sp'
  AND  source_object IN (
    'docuref',
    'docutype',
    'docuvalue',
    'ecorescategory'
  );
```

### Activate all at once (common + SP batches 1-3)

```sql
-- Activate all tables that have sample data (common + SP batches 1, 2, 3)
UPDATE [dbo].[ctl_source_registry]
SET    is_active  = 1,
       updated_by = 'platform_admin'
WHERE  domain_code  = 'sp'
  AND  source_object IN (
    -- common (shared SP + PRO)
    'caamateriallist',
    'caamateriallistline',
    'contactperson',
    'dirpartytable',
    'dirperson',
    'dirpersonname',
    'ecoresproducttranslation',
    'inventtable',
    'logisticsaddressstate',
    'logisticselectronicaddress',
    'logisticspostaladdress',
    -- SP batch 1
    'caaactivityreportsubmission',
    'caaserviceactivity',
    'caaserviceactivitystate',
    'caaspclaim',
    'caaspclaimline',
    'caaspcommunity',
    'caaspfacilitymaterial',
    -- SP batch 2
    'caasppricingrule',
    'caasproute',
    'caasptransactiontype',
    'caasptruck',
    'caastateoperating',
    -- SP batch 3
    'docuref',
    'docutype',
    'docuvalue',
    'ecorescategory'
  );
```

### Verify after activating

```sql
-- Check counts: active vs inactive per domain
SELECT domain_code, is_active, COUNT(*) AS tables
FROM   [dbo].[ctl_source_registry]
GROUP  BY domain_code, is_active
ORDER  BY domain_code, is_active DESC;

-- List all active SP tables that will be picked up by the pipeline
SELECT source_object,
       target_bronze_table,
       load_type,
       change_tracking_column,
       overlap_minutes,
       load_group
FROM   [dbo].[ctl_source_registry]
WHERE  domain_code = 'sp'
  AND  is_active   = 1
ORDER  BY load_group, source_object;
```

---

## Table Map: Sample Data Batch → `ctl_source_registry` Tables

| Batch | Notebook | Tables with `is_active` to set |
|-------|----------|-------------------------------|
| Common | `nb_insert_sample_data_common` | `caamateriallist`, `caamateriallistline`, `contactperson`, `dirpartytable`, `dirperson`, `dirpersonname`, `ecoresproducttranslation`, `inventtable`, `logisticsaddressstate`, `logisticselectronicaddress`, `logisticspostaladdress` |
| SP 1 | `nb_insert_sample_data_sp_1` | `caaactivityreportsubmission`, `caaserviceactivity`, `caaserviceactivitystate`, `caaspclaim`, `caaspclaimline`, `caaspcommunity`, `caaspfacilitymaterial` |
| SP 2 | `nb_insert_sample_data_sp_2` | `caasppricingrule`, `caasproute`, `caasptransactiontype`, `caasptruck`, `caastateoperating` |
| SP 3 | `nb_insert_sample_data_sp_3` | `docuref`, `docutype`, `docuvalue`, `ecorescategory` |

> **Note:** Tables that are inactive in `ctl_source_registry` (e.g. `agreementheader`,
> `serviceprovidertransaction`) are skipped by the pipeline's `lkp_ctl_tables` query. Only
> activate a table once its landing Delta table exists in `lh_landing_d365`.
