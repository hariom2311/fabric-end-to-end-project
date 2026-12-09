# Incremental Load Strategy

---

## Table of Contents
1. [Summary](#1-summary)
2. [Architecture Overview](#2-architecture-overview)
3. [Orchestration and Run Modes](#3-orchestration-and-run-modes)
4. [Landing to Bronze: Setting the Read Window](#4-landing-to-bronze-setting-the-read-window)
5. [Watermarks and Audit Timestamps](#5-watermarks-and-audit-timestamps)
6. [Load Flow — Layer by Layer](#6-load-flow--layer-by-layer)
7. [Failures and Re-runs](#7-failures-and-re-runs)

---

## 1. Summary

This document explains how source data is loaded incrementally from the landing lakehouse through Bronze, Silver and Gold to the Power BI models. Each run moves only what is new since the last successful run, and any run can be repeated safely.

| Principle | What it means |
|---|---|
| No custom extraction from source | The managed sync layer keeps the landing lakehouse up to date automatically |
| Our own copy in Bronze | An append-only copy of every change, in one schema per domain, so nothing is lost if the sync is removed or broken |
| One schedule per domain, steps in order | `pl_orchestrate_a` and `pl_orchestrate_b` run on schedules with the same interval and start time; each loads its domain's Bronze, then runs Silver, Gold and the model refresh |
| A watermark per layer | Bronze reads by arrival time (`SinkModifiedOn`). Silver reads Bronze `lh_ingested_ts`. Gold reads Silver `lh_updated_ts` |
| Every load is a batch | RUNNING → then COMMITTED, FAILED or SKIPPED. A layer reads only committed data, and its watermark moves last |
| Nothing is hard-deleted | The source system uses soft deletes only; all data is kept in every layer |

---

## 2. Architecture Overview

```
Source System
    |
    | (managed sync — Microsoft-managed)
    ▼
lh_landing_plt  (read-only shortcuts, current state only)
    |                 |
    | domain A filter | domain B filter
    ▼                 ▼
lh_brz_plt
  schema_a.brz_*   schema_b.brz_*
    |                       |
    ▼                       ▼
lh_slv_a               lh_slv_b
    |                       |
    ▼                       ▼
lh_gld_a               lh_gld_b
    |                       |
    ▼                       ▼
Semantic model         Semantic model
(Direct Lake)          (Direct Lake)
```

| Layer | What it holds | Loaded by | Watermark |
|---|---|---|---|
| Landing (`lh_landing_plt`) | Read-only sync tables, current state only | Managed sync (platform-managed) | None |
| Bronze (`lh_brz_plt`) | Append-only copy: `schema_a.brz_<entity>` and `schema_b.brz_<entity>`, each with only that domain's rows | `pl_brz_ingest_source` + `nb_brz_ingest_generic` | `SinkModifiedOn`, per table and domain |
| Silver (`lh_slv_<d>`) | `slv_<d>_<entity>` in business names; history where required | `pl_slv_transform_<d>` + `nb_slv_transform_generic` | Bronze `lh_ingested_ts` |
| Gold (`lh_gld_<d>`) | `dim_` and `fact_` star schemas; Direct Lake models | `pl_gld_transform_<d>` + `nb_gld_transform_*` | Silver `lh_updated_ts` |

**Why Bronze is a physical copy:**
The landing area holds only the current row per source record, and disappears if the sync connection is removed. Bronze keeps every change so Silver can be rebuilt at any time. This is a recorded exception to the zero-copy principle — the reason is that the landing area is not a durable history store.

---

## 3. Orchestration and Run Modes

```
30-min schedule A                    30-min schedule B
(same start time as B)               (same start time as A)
        |                                    |
        ▼                                    ▼
pl_orchestrate_a                  pl_orchestrate_b
 (DS-Platform Ingestion)           (DS-Platform Ingestion)
 sets correlation_id = run ID       sets correlation_id = run ID
        |                                    |
   step 1: Bronze                       step 1: Bronze
        |                                    |
   step 2: Silver                       step 2: Silver
   (cross-workspace call)               (cross-workspace call)
        |                                    |
   step 3: Gold (if Silver OK)          step 3: Gold (if Silver OK)
        |                                    |
   step 4: Model refresh               step 4: Model refresh
   (only after Gold commits)            (only after Gold commits)
```

**Run modes:**

| Mode | When used |
|---|---|
| Incremental (default) | Each layer loads what is new since its watermark |
| Replay | Reloads one batch, e.g. after quarantined rows are fixed |
| Full (Silver) | Rebuilds one, several or all Silver tables from Bronze |
| Backfill (Gold) | Rebuilds Gold for a program year or date range |

**Full reload of Silver:**
1. Start `pl_orchestrate_<d>` with run mode `full` and the tables to rebuild (or all).
2. The Silver watermark for those tables is reset; every COMMITTED Bronze row is re-read in order of `modifiedon`.
3. The rebuilt table is checked against Bronze before it replaces the current one; Delta time travel keeps the old version for rollback.
4. Gold then runs in backfill mode for the affected program years.

---

## 4. Landing to Bronze: Setting the Read Window

Bronze reads each landing table by `SinkModifiedOn` — the time the managed sync wrote the row. Two approaches were evaluated.

### Approach 1: Newest SinkModifiedOn (no overlap)

```
Watermark = W (last committed value)
Window end = MAX(SinkModifiedOn) in the landing table, taken once at run start

Read condition: SinkModifiedOn > W AND SinkModifiedOn <= window_end
Watermark saved on COMMIT = window_end
```

No rows are read twice (except on a re-run).

### Approach 2: Newest SinkModifiedOn with 5-minute overlap (recommended)

```
Watermark = W
overlap_minutes = 5

Adjusted start = W - 5 minutes
Window end = MAX(SinkModifiedOn) in the landing table, taken once at run start

Read condition: SinkModifiedOn > (W - 5 min) AND SinkModifiedOn <= window_end
Watermark saved on COMMIT = window_end (same as Approach 1)
```

The overlap catches a row that becomes readable slightly out of stamp order — a case the sync platform does not explicitly document. The last 5 minutes are re-read on every run; Silver deduplicates these copies (keeps the newest row per business key).

| Aspect | Approach 1 | Approach 2 (recommended) |
|---|---|---|
| Read window | After watermark → newest stamp | After watermark minus 5 min → newest stamp |
| Watermark saved | Newest stamp read | Newest stamp read (same) |
| Rows copied twice | No (only on a re-run) | Yes — last 5 min on every run (small) |
| Late-arriving rows | Missed; caught by reconciliation | Caught if within 5 minutes |
| Silver deduplication needed | Only on re-runs | Every run |
| Setting in `ctl_source_registry` | `overlap_minutes = 0` | `overlap_minutes = 5` |

**Why Approach 2:**
- Keeps the one-clock rule (both window end and watermark come from the sync platform's `SinkModifiedOn`, never from our control database clock).
- Catches a row that becomes readable out of stamp order.
- Cost is small: with a 30-minute interval, only ~5 minutes of changes are re-read. Silver deduplicates these; they never change Silver or reach Gold.

**Watermark format:**
All timestamps in Fabric and in the control database use:
```
Format: MM/DD/YYYY HH:mm:ss +00:00 UTC
Type: datetime (whole seconds — truncate, never round up)
Example: 12/03/2026 14:30:00 +00:00 UTC
```

Truncate to whole seconds before comparing with the watermark, otherwise a value that is always a fraction of a second later than the saved watermark means no run ever ends as SKIPPED.

---

## 5. Watermarks and Audit Timestamps

| Layer | Reads | Watermark column | Saved in `ctl_watermark` |
|---|---|---|---|
| Bronze | Landing rows that pass the domain filter, `SinkModifiedOn` after the domain's Bronze watermark (minus overlap) | `SinkModifiedOn` (set by the sync platform) | End of the read window |
| Silver | Rows of COMMITTED Bronze batches not yet read by the domain | Bronze `lh_ingested_ts` | Highest Bronze `lh_ingested_ts` read |
| Gold | Silver rows changed since the last Gold load | Silver `lh_updated_ts` | Highest Silver `lh_updated_ts` read |

**Layer timestamps on every row:**

| Layer and action | `lh_inserted_ts` | `lh_updated_ts` |
|---|---|---|
| Bronze: append | New date (batch start time) | Not used (append-only) |
| Silver: new record or new SCD2 version | New date | New date |
| Silver: close old SCD2 version | Unchanged | Changed |
| Silver or Gold: nothing changed | Unchanged | Unchanged |
| Gold: dimension merge (insert) | New date | New date |
| Gold: dimension merge (update) | Unchanged | New date |
| Gold: fact | New date on insert | New date on insert or update |

**Key rule:** `lh_inserted_ts` is set once when the row is first written and never changes. `lh_updated_ts` changes on every update. These are the layer's own audit timestamps — they are not the source system's `created_on` and `modified_on`, which keep their source values in every layer.

---

## 6. Load Flow — Layer by Layer

### Bronze

```
For each source table per domain:
1. Lookup: read MAX(SinkModifiedOn) from landing → @to
2. Compare @to (truncated to seconds) with watermark → if equal, SKIP
3. usp_ops_open_batch → batch RUNNING, returns @from
4. nb_brz_ingest_generic:
     filter: SinkModifiedOn > (@from - overlap_minutes) AND <= @to
     AND passes domain row filter
     append to schema_<d>.brz_<entity>
     write lh_ingested_ts, source_system, batch_id, correlation_id
     schema merge ON
5. usp_ops_close_batch:
     → COMMITTED: watermark moves to @to
     → FAILED: watermark unchanged, alert raised
```

### Silver

```
1. usp_ops_open_batch → @from (Silver watermark), @to (cut-off time)
2. Check: any COMMITTED Bronze batches with lh_ingested_ts > @from AND <= @to?
   → None: batch SKIPPED
3. Stage 1 — nb_slv_transform_generic (once per Bronze table):
     - Apply ctl_column_mapping (rename, cast types, derive state/year)
     - Run ctl_dq_rules: reject stops run; quarantine holds row; warn loads and counts
     - Quarantine → qtn_<source>_<entity>
     - Write: final Silver table OR join input table
     - Dedup: keep newest row per business key (by versionnumber); hash unchanged → no write
4. Stage 2 — nb_slv_transform_<entity> (for tables from multiple source tables):
     - Join stage-1 tables
     - Run same DQ checks
     - Quarantine → qtn_slv_<entity>
     - Write final joined table
5. usp_ops_close_batch:
     → COMMITTED: Silver watermark moves to highest Bronze lh_ingested_ts read
     → FAILED: watermark unchanged
```

### Gold

```
1. usp_ops_open_batch → @from (Gold watermark), @to
2. Check: any COMMITTED Silver batches with lh_updated_ts > @from AND <= @to?
   → None: batch SKIPPED; model NOT refreshed
3. Dimension notebooks (parallel):
     nb_gld_transform_dim_<entity>
     MERGE on business key; stable <entity>_sk; Unknown row = -1
4. Fact notebooks (after dimensions):
     nb_gld_transform_fact_<process>
     Overwrite by partition (state + program year)
     One Delta commit per table
5. nb_gld_reconcile → check counts/totals Silver vs Gold
6. Write ctl_run_log
7. usp_ops_close_batch:
     → COMMITTED: Gold watermark moves to highest Silver lh_updated_ts read
     → FAILED: watermark unchanged, model NOT refreshed
8. Refresh semantic model (ONLY after COMMITTED)
```

---

## 7. Failures and Re-runs

Running the load again is the fix — no manual cleanup needed.

| Situation | What happens | Recovery |
|---|---|---|
| A Bronze table fails | Batch FAILED; rows never read downstream; watermark unchanged | Next run: new `batch_id` from the same watermark |
| Run cancelled, batch left RUNNING | `usp_ops_open_batch` marks it FAILED on the next run | Reloaded from the last committed watermark |
| Silver fails | Watermark unchanged; Gold and model refresh do not start; reports keep the last good data | Next run re-reads the same Bronze rows; MERGE gives the same result |
| Gold or reconciliation fails | Model not refreshed; reports keep the last good data | Next run reads same Silver rows; rewrites same partitions |
| Landing SQL endpoint lags | Rows not yet visible are not read | Read in the next run; newest stamp and rows come from the same source |
| Rows fail quality rules | Quarantined in `qtn_<source>_<entity>`; the rest load | Fixed, then replayed |
| Control database unavailable | Pipelines stop; watermarks hold | The next run catches up |

Every batch writes `ctl_batch` and `ctl_run_log`. The monitoring activator (`act_plt_pipeline_monitoring`) alerts on failed or long-running batches.
