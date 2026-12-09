# Metadata Strategy and Control Tables

---

## Table of Contents
1. [Summary](#1-summary)
2. [Metadata Categories](#2-metadata-categories)
3. [Control Store](#3-control-store)
4. [Control Table Catalogue](#4-control-table-catalogue)
5. [Lineage Columns and Batch Identifiers](#5-lineage-columns-and-batch-identifiers)
6. [How Pipelines Use the Control Tables](#6-how-pipelines-use-the-control-tables)
7. [Stored Procedures](#7-stored-procedures)

---

## 1. Summary

The platform uses metadata-driven loads: generic pipelines and notebooks read what to load and how from control tables. Adding a new source table is a metadata change, not a new pipeline.

- **Two kinds of metadata:** configuration (what should happen) and operational (what did happen).
- **Central store:** one SQL database, `sqldb_plt`, in DS-Platform Ingestion, holds control tables for every layer and domain.
- **Environment values** sit in Variable Libraries (`vl_<domain>`), not in the control tables.
- **No secrets** in metadata. Connections are referenced by Variable Library values.

---

## 2. Metadata Categories

| Category | Purpose | Where it is held | Examples |
|---|---|---|---|
| Configuration | Tells pipelines what to load and how | `ctl_` tables in `sqldb_plt`; changed through a reviewed release | `ctl_source_registry`, `ctl_column_mapping`, `ctl_dq_rules` |
| Operational | Records what each batch did, and where the next batch starts | `ctl_` tables in `sqldb_plt`; written by every batch | `ctl_batch`, `ctl_run_log`, `ctl_watermark`, `ctl_quarantine_log` |
| Environment | Values that differ between Dev, QA, UAT and Prod | Variable Libraries `vl_plt`, `vl_a`, `vl_b` | Workspace IDs, connection references (`conn_<source>_<env>`) |
| Lineage columns | Ties every data row to the batch that wrote it | On every Bronze, Silver and Gold row | `source_system`, `lh_ingested_ts`, `batch_id`, `correlation_id` |

---

## 3. Control Store

**One central SQL database: `sqldb_plt`** in DS-Platform Ingestion.

```
DS-Platform Ingestion
  sqldb_plt
    ├── ctl_source_registry      ← configuration: Bronze sources
    ├── ctl_column_mapping       ← configuration: source-to-business name map
    ├── ctl_dq_rules             ← configuration: data quality rules
    ├── ctl_recon_rule           ← configuration: reconciliation checks
    ├── ctl_target_object        ← configuration: Silver and Gold table patterns
    ├── ctl_object_dependency    ← configuration: table dependency map
    ├── ctl_batch                ← operational: one row per pipeline execution
    ├── ctl_watermark            ← operational: next-batch start per object+layer
    ├── ctl_run_log              ← operational: one row per object per batch
    └── ctl_quarantine_log       ← operational: pointer to quarantined rows
```

The domain workspaces DS-Domain A Data and DS-Domain B Data read and write `sqldb_plt` for their own domain-code rows. Domain-owned rows carry a domain code (`plt`, `a`, `b`).

---

## 4. Control Table Catalogue

### ctl_source_registry

One row per source table per domain loaded into Bronze.

| Column | Description |
|---|---|
| `source_system` | Source system code (e.g. `erp`, `crm`, `hr`) |
| `source_object` | Source table name as it appears in the landing lakehouse |
| `domain_code` | Which domain this row belongs to (`a` or `b`) |
| `target_schema` | Bronze schema to write into (`a` or `b`) |
| `target_table` | Bronze table name (`brz_<entity>`) |
| `row_filter` | SQL filter expression to select only this domain's rows |
| `load_type` | `incremental` or `full` |
| `watermark_column` | Column used as the incremental watermark (e.g. `SinkModifiedOn`) |
| `overlap_minutes` | Overlap for the read window (default `5`; `0` = no overlap) |
| `key_columns` | Business key columns (comma-separated) |
| `load_group` | Groups tables that load together |
| `is_active` | `1` = active; `0` = skip this table |

### ctl_column_mapping

Source column → business name and data type, per domain.

| Column | Description |
|---|---|
| `domain_code` | `a`, `b` or `plt` |
| `target_table` | Silver table this mapping applies to |
| `source_column` | Column name as it arrives in Bronze |
| `target_column` | Business name in Silver |
| `data_type` | Target Silver data type |
| `sensitivity_flag` | `1` if the column contains sensitive data |

### ctl_dq_rules

Quality checks applied before each Silver write.

| Column | Description |
|---|---|
| `rule_id` | Rule identifier (e.g. `DQ01_schema`, `DQ04_not_null`) |
| `domain_code` | `plt` for generic rules; domain code for table rules |
| `target_table` | `*` for generic rules; specific table for table rules |
| `rule_expression` | The check to evaluate (SQL expression or rule type code) |
| `severity` | `reject` / `quarantine` / `warn` |
| `is_active` | `1` = active; `0` = rule skipped |

### ctl_target_object

One row per Silver or Gold table.

| Column | Description |
|---|---|
| `domain_code` | `a` or `b` |
| `layer` | `slv` or `gld` |
| `target_table` | Full table name (e.g. `slv_a_provider`) |
| `load_pattern` | `SCD1`, `SCD2`, `append` or `rebuild` |
| `business_key_columns` | Comma-separated list of key columns |
| `is_active` | `1` = active |

### ctl_object_dependency

Which inputs each Silver or Gold table reads; used for load order and lineage.

| Column | Description |
|---|---|
| `domain_code` | `a` or `b` |
| `target_table` | The table being loaded |
| `input_table` | A table it reads from |

### ctl_recon_rule

Reconciliation checks between layers (counts, totals).

| Column | Description |
|---|---|
| `domain_code` | Domain code |
| `rule_id` | Rule identifier |
| `source_table` | Input layer table |
| `target_table` | Output layer table |
| `measure` | Column or expression to compare (e.g. `COUNT(*)`, `SUM(amount)`) |
| `tolerance` | Acceptable difference (absolute or percentage) |

### ctl_batch

One row per pipeline execution (batch).

| Column | Description |
|---|---|
| `batch_id` | Unique batch identifier (auto-increment or UUID) |
| `domain_code` | Which domain this batch belongs to |
| `layer` | `brz`, `slv` or `gld` |
| `correlation_id` | Run ID of the orchestration pipeline; ties all layers together |
| `pipeline` | Pipeline item name |
| `trigger_type` | `SCHEDULE`, `ORCHESTRATED` (started by parent), or `MANUAL` |
| `start_time` | Batch start (UTC) |
| `end_time` | Batch end (UTC); null while RUNNING |
| `status` | `RUNNING`, `COMMITTED`, `FAILED` or `SKIPPED` |
| `retry_of_batch_id` | `batch_id` of the failed batch this retries (null if first attempt) |
| `error_summary` | Short error message if FAILED |

### ctl_watermark

Where the next batch starts for each source object and layer.

| Column | Description |
|---|---|
| `domain_code` | Domain code |
| `object_name` | Source table or Silver/Gold table name |
| `layer` | `brz`, `slv` or `gld` |
| `watermark_value` | Last committed watermark (datetime, `MM/DD/YYYY HH:mm:ss +00:00 UTC`) |
| `last_committed_batch_id` | `batch_id` of the last COMMITTED batch |

### ctl_run_log

One row per object processed in a batch.

| Column | Description |
|---|---|
| `batch_id` | Which batch |
| `domain_code` | Domain code |
| `object_name` | Which source or target table |
| `layer` | `brz`, `slv` or `gld` |
| `rows_read` | Rows read from the input |
| `rows_written` | Rows written to the target |
| `rows_quarantined` | Rows sent to quarantine |
| `watermark_from` | Start of the read window |
| `watermark_to` | End of the read window |
| `status` | `COMMITTED`, `FAILED` or `SKIPPED` |
| `error_detail` | Detailed error if failed |

### ctl_quarantine_log

Pointer to rows held back by quality rules.

| Column | Description |
|---|---|
| `batch_id` | Which batch quarantined these rows |
| `domain_code` | Domain code |
| `layer` | `slv` or `gld` |
| `object_name` | Which table |
| `rule_id` | Which rule fired |
| `quarantine_table` | Where the rows went (e.g. `qtn_erp_account`) |
| `row_count` | How many rows were held back |

---

## 5. Lineage Columns and Batch Identifiers

Every Bronze, Silver and Gold row carries these columns:

| Column | Meaning |
|---|---|
| `source_system` | Source system code the row came from (e.g. `erp`, `crm`) |
| `lh_ingested_ts` | When the batch that wrote the Bronze row started (UTC); set once, never changes |
| `lh_inserted_ts` | When the Silver/Gold row was first inserted (UTC); set once, never changes |
| `lh_updated_ts` | When the Silver/Gold row was last updated (UTC); changes on every update |
| `batch_id` | Identifies the batch that wrote this row; links to `ctl_batch` |
| `correlation_id` | Links all work done in one orchestration run across all layers; set by the orchestration pipeline and passed down |

**`correlation_id` flow:**
```
pl_orchestrate_a sets correlation_id = its own run ID
  → passes to pl_brz_ingest_source → nb_brz_ingest_generic → Bronze rows
  → passes to pl_slv_transform_a → nb_slv_transform_generic → Silver rows
  → passes to pl_gld_transform_a → nb_gld_transform_* → Gold rows
  → stored in ctl_batch for every layer's batch
```

A Gold row can be traced back through Silver to its Bronze load using `correlation_id` and `batch_id`.

---

## 6. How Pipelines Use the Control Tables

Every generic notebook follows the same 10-step cycle:

```
1. Check for new input
     Bronze: source changes after the watermark
     Silver: committed Bronze batches after the watermark
     Gold: committed Silver batches after the watermark
   → If nothing new: write one ctl_batch row (status = SKIPPED), end

2. Insert ctl_batch row
     status = RUNNING
     new batch_id, domain_code, layer, correlation_id

3. Read the active work list
     Bronze: ctl_source_registry for the domain's load group
     Silver/Gold: ctl_target_object for the domain and layer

4. For each object: read its watermark from ctl_watermark

5. Load the data
     Write lineage columns (source_system, lh_ingested_ts, batch_id, correlation_id) on every row

6. Apply ctl_dq_rules
     Failed rows → quarantine table + ctl_quarantine_log entry

7. Write ctl_run_log row
     (counts: rows read, written, quarantined; watermark from/to)

8. Run ctl_recon_rule checks

9. If all objects succeeded:
     Update ctl_batch → status = COMMITTED
     Update ctl_watermark → new watermark value
     (Both in one transaction)

10. If anything failed:
     Update ctl_batch → status = FAILED
     Leave ctl_watermark unchanged
     Raise alert (via act_plt_pipeline_monitoring)
```

---

## 7. Stored Procedures

| Procedure | Purpose |
|---|---|
| `usp_ops_open_batch` | Opens a new RUNNING batch; returns `@from` (last committed watermark) and `@to` (cut-off time); marks older RUNNING batches for the same object+domain as FAILED; uses a lock so concurrent calls stay safe |
| `usp_ops_close_batch` | Sets batch end time from the database clock, marks batch COMMITTED and moves the watermark in one transaction; or marks FAILED and leaves the watermark unchanged |
| `usp_ops_get_slv_metadata` | Returns `ctl_metadata` for a Silver table: its `ctl_target_object` row, `ctl_column_mapping` rows, `ctl_dq_rules` rows and `ctl_object_dependency` rows; called by a Lookup activity in `pl_slv_transform_<d>` |
