# Pipeline Structure

---

## Table of Contents
1. [Summary](#1-summary)
2. [Data Flow Diagram](#2-data-flow-diagram)
3. [Workspaces and Pipelines](#3-workspaces-and-pipelines)
4. [Pipeline Orchestration](#4-pipeline-orchestration)
5. [Layer by Layer — Bronze](#5-layer-by-layer--bronze)
6. [Layer by Layer — Silver](#6-layer-by-layer--silver)
7. [Layer by Layer — Gold](#7-layer-by-layer--gold)
8. [Write Patterns and Re-run Behaviour](#8-write-patterns-and-re-run-behaviour)
9. [Assumptions and Risks](#9-assumptions-and-risks)

---

## 1. Summary

The platform workspace lands source data into an append-only Bronze lakehouse with one schema per domain; each schema holds only that domain's rows. Each domain then builds its own Silver and Gold lakehouses. Each domain has one orchestration pipeline on a short-interval schedule that runs Bronze, Silver, Gold and model refresh in order.

| At a glance | What it means |
|---|---|
| Bronze split by domain | Each domain's source tables are copied into its own Bronze schema, each with only that domain's rows |
| One schedule per domain | `pl_orchestrate_a` and `pl_orchestrate_b` each run Bronze, Silver, Gold and the model refresh for their domain |
| Nothing new, no work | A run that finds no new data ends as SKIPPED without starting compute |
| Generic notebooks | `nb_brz_ingest_generic` serves every Bronze table of both domains; `nb_slv_transform_generic` loads every Bronze table into Silver |
| Same item in every environment | Environment values come from the Variable Library; items are promoted unchanged |

---

## 2. Data Flow Diagram

```
Source System
    |
    | (managed sync — no custom extraction)
    ▼
lh_landing_plt  (read-only shortcuts, current state only)
    |
    | nb_brz_ingest_generic
    | (domain row filter per table)
    ▼
lh_brz_plt
  schema_a.brz_<entity>     schema_b.brz_<entity>
    |                              |
    | pl_orchestrate_a             | pl_orchestrate_b
    | (own schedule)               | (same interval, same start)
    ▼                              ▼
lh_slv_a                      lh_slv_b
  dbo.slv_a_<entity>            dbo.slv_b_<entity>
    |                              |
    ▼                              ▼
lh_gld_a                      lh_gld_b
  dbo.dim_<entity>               dbo.dim_<entity>
  dbo.fact_<process>             dbo.fact_<process>
    |                              |
    ▼                              ▼
Semantic model (Direct Lake)   Semantic model (Direct Lake)
    |                              |
    ▼                              ▼
Power BI Reports / App         Power BI Reports / App
```

OneLake security limits each domain to its own Bronze schema. Silver reads its Bronze schema by OneLake path, without shortcuts.

---

## 3. Workspaces and Pipelines

| Workspace | Holds |
|---|---|
| DS-Platform Ingestion | `lh_landing_plt` (read-only shortcuts); `lh_brz_plt` (schemas a and b); `sqldb_plt` (control tables, `usp_ops_open_batch`, `usp_ops_close_batch`, `usp_ops_get_slv_metadata`); `vl_plt`; `pl_orchestrate_a`, `pl_orchestrate_b`, `pl_brz_ingest_source`, `nb_brz_ingest_generic` |
| DS-Domain A Data | `lh_slv_a`, `lh_gld_a`; `vl_a`; `pl_slv_transform_a`, `nb_slv_transform_generic`, `nb_slv_transform_shared`, `nb_slv_dq_rules`, the join notebooks `nb_slv_transform_<entity>`, `pl_gld_transform_a`, Gold notebooks; `a_<report_name>_sm`, `a_<subject>_app` |
| DS-Domain B Data | Same items with the `b` code: `lh_slv_b`, `lh_gld_b`; `vl_b`; `pl_slv_transform_b`, `pl_gld_transform_b`; `b_<report_name>_sm`, `b_<subject>_app` |

| Pipeline | Started by | What it does |
|---|---|---|
| `pl_orchestrate_<d>` | Schedule (short interval); same interval and start time for both domains | Ends at once if its previous run is still running. Sets `correlation_id` to its run ID and runs `pl_brz_ingest_source` for its domain; once Bronze finishes (even if an entity failed), invokes `pl_slv_transform_<d>` and, when Silver succeeds, `pl_gld_transform_<d>` in the domain workspace |
| `pl_brz_ingest_source` | `pl_orchestrate_<d>` | For each active entity of the domain in `ctl_source_registry` with new rows: open a batch, append the rows that pass the domain row filter to `lh_brz_plt` in schema `<d>` with `nb_brz_ingest_generic`, then commit or fail |
| `pl_slv_transform_<d>` | `pl_orchestrate_<d>` | For each Silver table with COMMITTED Bronze batches: a Lookup runs `usp_ops_get_slv_metadata`, then `nb_slv_transform_generic` applies mapping, DQ rules, quarantine and the table's load pattern; then one join notebook per table built from several source tables; commit or fail |
| `pl_gld_transform_<d>` | `pl_orchestrate_<d>` | Dimension-then-fact notebooks write `lh_gld_<d>`, reconcile, log, then refresh `<d>_<report_name>_sm` |

---

## 4. Pipeline Orchestration

```
Short-interval schedule A          Short-interval schedule B
(same interval + start time)       (same interval + start time)
        |                                   |
        ▼                                   ▼
pl_orchestrate_a               pl_orchestrate_b
(DS-Platform Ingestion)        (DS-Platform Ingestion)
        |                                   |
        | 1. Bronze                         | 1. Bronze
        ▼                                   ▼
pl_brz_ingest_source           pl_brz_ingest_source
  (schema_a of lh_brz_plt)       (schema_b of lh_brz_plt)
        |                                   |
        | 2. Silver (cross-workspace call)  | 2. Silver (cross-workspace call)
        ▼                                   ▼
pl_slv_transform_a             pl_slv_transform_b
(DS-Domain A workspace)        (DS-Domain B workspace)
        |                                   |
        | 3. Gold (if Silver succeeded)     | 3. Gold (if Silver succeeded)
        ▼                                   ▼
pl_gld_transform_a             pl_gld_transform_b
  → dim notebooks                 → dim notebooks
  → fact notebooks                → fact notebooks
  → reconcile                     → reconcile
  → model refresh                 → model refresh
```

**Step-by-step:**

1. Two short-interval schedules start `pl_orchestrate_a` and `pl_orchestrate_b`. If a domain's previous run is still going, its new run ends at once.
2. Each orchestration pipeline runs `pl_brz_ingest_source` for its own domain. Tables with no new rows are SKIPPED.
3. When Bronze finishes, the orchestration pipeline invokes `pl_slv_transform_<d>` in the domain workspace. Silver loads only entities whose Bronze batches COMMITTED.
4. When Silver succeeds, the orchestration pipeline invokes `pl_gld_transform_<d>`. Gold and the model refresh follow only if Silver succeeded.
5. Every Invoke pipeline activity has a timeout, so a hung child fails its branch instead of holding the orchestration pipeline.
6. The two domains run separately — a failure in one does not affect the other.

**Watermarks:**

```
Bronze watermark → SinkModifiedOn (arrival time in the landing area)
Silver watermark → Bronze lh_ingested_ts
Gold watermark   → Silver lh_updated_ts

Each layer's watermark moves forward ONLY after its own batch commits (COMMITTED).
On failure, the watermark is unchanged and the next run retries from the same point.
```

---

## 5. Layer by Layer — Bronze

**Purpose:** append-only copy of every source change, in one schema per domain, with full history.

**Why copy when the landing area already has the data:**
The landing area holds only the current state and disappears if the sync connection is removed. Bronze keeps every change so Silver can be rebuilt at any time without re-hitting the source system.

**Domain split:**
`ctl_source_registry` has one row per source table per domain, with the domain code, the target schema and a row filter. Each domain's run reads its own rows; a table that both domains need is copied into both schemas, each with only its own rows.

**Load flow:**

```
1. Lookup: read max(SinkModifiedOn) from landing table → @to
2. If @to <= domain's last committed watermark → SKIP
3. usp_ops_open_batch → opens a RUNNING batch, returns @from
4. nb_brz_ingest_generic:
     - reads landing rows where SinkModifiedOn > (@from - overlap_minutes) AND <= @to
     - applies domain row filter
     - appends to schema_<d>.brz_<entity> in lh_brz_plt
     - writes lineage columns: source_system, lh_ingested_ts, batch_id, correlation_id
     - schema merge ON (new source columns auto-added)
5. usp_ops_close_batch:
     - on success → batch COMMITTED, watermark moves to @to
     - on failure → batch FAILED, alert raised
```

**Bronze column rules:**
- All source columns kept (even ones not needed yet)
- `lh_ingested_ts` = batch start time (UTC); set once, never changes
- `source_system` = source system code
- `batch_id` = links to `ctl_batch`
- `correlation_id` = run ID of the orchestration pipeline

**Schema changes:**
- New source column → added to Bronze in the same commit (schema merge)
- Removed source column → stays in Bronze with nulls
- Changed column type → batch FAILS until an engineer aligns the column

**Re-run:** nothing is deleted. Rows of a batch that is not COMMITTED are ignored downstream. The retry gets a new `batch_id` from the same watermark.

---

## 6. Layer by Layer — Silver

**Purpose:** cleaned, typed, deduplicated, standardized data with full history where required.

**Reading Bronze:**
- Silver notebooks read the domain's schema in `lh_brz_plt` directly by OneLake path, not through shortcuts.
- `usp_ops_open_batch` opens the Silver batch and returns `@from` (the Silver watermark) and `@to` (the cut-off time).
- Only Bronze batches COMMITTED with an end time after `@from` and up to `@to` are read.
- If there are none, the batch ends as SKIPPED.

**Two-stage load:**

```
Stage 1 — nb_slv_transform_generic (one run per Bronze table):
  - Lookup runs usp_ops_get_slv_metadata → passes ctl_metadata to notebook
  - Apply ctl_column_mapping (rename to business names, derive state and program year)
  - Run ctl_dq_rules (DQ check)
  - Quarantine failed rows → qtn_<source>_<entity>
  - Write to dbo schema: either a final Silver table (slv_<d>_<entity>)
    or a join input table (slv_<d>_<source_table>)

Stage 2 — nb_slv_transform_<entity> (for tables built from several source tables):
  - Join the current stage-1 tables
  - Run same DQ checks
  - Quarantine to qtn_slv_<entity>
  - Write the final joined table (e.g. slv_a_service_provider)
```

**Write patterns:**

| Load pattern | How it works |
|---|---|
| SCD1 | MERGE on business key; matched rows updated, new rows inserted |
| SCD2 | MERGE on business key; a change closes the current version (`valid_to` = now, `is_current` = 0) and inserts a new one (`valid_to` = 9999-12-31, `is_current` = 1) |
| Append | New rows only; no updates to existing rows |
| Rebuild | Full overwrite; re-reads all Bronze rows for the table |

**Deleted source records:** marked `is_deleted = 1`; never hard-deleted from Silver.

---

## 7. Layer by Layer — Gold

**Purpose:** star-schema (dim + fact) tables for Power BI Direct Lake models. Row-level security by state enforced at the data layer via OneLake security.

**Reading Silver:**
- Gold notebooks read `lh_slv_<d>` directly (same workspace, no shortcuts needed).
- `usp_ops_open_batch` opens the Gold batch and returns `@from` and `@to`.
- Only Silver batches COMMITTED with an end time after `@from` and up to `@to` are read.
- If nothing is new, the batch ends as SKIPPED.

**Load order inside `pl_gld_transform_<d>`:**

```
1. Dimension notebooks (run in parallel):
     nb_gld_transform_dim_<entity> → writes dim_<entity>
     (MERGE on business key; stable surrogate keys <entity>_sk; Unknown row = -1)

2. Fact notebooks (after dimensions):
     nb_gld_transform_fact_<process> → writes fact_<process>
     (Overwrite by partition: state + program year; one Delta commit per table)

3. nb_gld_reconcile
   → checks row counts and totals between Silver and Gold

4. Write ctl_run_log

5. usp_ops_close_batch → batch COMMITTED, Gold watermark moves to @to

6. Refresh semantic model (only after Gold commits)
```

**Re-run behaviour for Gold facts:** partition overwrite — the same partition is replaced, never doubled.

---

## 8. Write Patterns and Re-run Behaviour

| Layer | Write pattern | On re-run |
|---|---|---|
| Bronze | Append with `batch_id`; counts only once COMMITTED | Failed batch rows are ignored; retry appends under a new `batch_id` |
| Silver | By load pattern in `ctl_target_object`: SCD1 or SCD2 MERGE on business key, append or rebuild | Unchanged rows are not rewritten and add no SCD2 version |
| Gold dimensions | MERGE on business key; stable surrogate keys, Unknown row = -1 | Same result every run |
| Gold facts | Overwrite by partition (state + program year), one Delta commit per table | Partition replaced, never doubled |

---

## 9. Assumptions and Risks

| Assumption | How it is confirmed |
|---|---|
| Each source landing table has a column or Delta version that identifies changed rows | Inspect in the pilot; record in `ctl_source_registry` |
| Source deletes are visible in the landing tables (soft-delete flag) | Check in the pilot; set delete handling in `nb_slv_transform_generic` |
| `nb_brz_ingest_generic` can read landing tables directly from OneLake | Test in Dev |
| `pl_orchestrate_a` and `pl_orchestrate_b`, in DS-Platform Ingestion, can invoke pipelines in domain workspaces | Build spike in Dev; identity and least-privilege role in an ADR |
| One full domain run fits within the near-real-time target, with both domains running at the same time | Measure in Dev |

| Risk | Handling |
|---|---|
| A domain run takes longer than the interval | The new run of that domain ends at once while the previous one is running |
| One failed Bronze entity holds back its domain | Silver starts when Bronze completes; it reads only COMMITTED batches |
| Gold reads Silver while it is being written | Gold runs after Silver; on manual runs it ends as SKIPPED while Silver is still running |
| Reports show a partly loaded Gold batch | Semantic model refresh happens only after the Gold batch commits |
| A cancelled run leaves a batch RUNNING | `usp_ops_open_batch` marks older RUNNING batches FAILED on the next run |
