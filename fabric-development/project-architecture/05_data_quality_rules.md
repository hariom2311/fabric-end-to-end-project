# Data Quality Rules — Silver Layer

---

## Table of Contents
1. [Summary](#1-summary)
2. [Where the Checks Run](#2-where-the-checks-run)
3. [Rule Severities](#3-rule-severities)
4. [Generic Rules (All Silver Tables)](#4-generic-rules-all-silver-tables)
5. [Table Rules (from Data Mapping Sheet)](#5-table-rules-from-data-mapping-sheet)
6. [Additional Rules Not Yet Built](#6-additional-rules-not-yet-built)
7. [How Rules Are Applied](#7-how-rules-are-applied)

---

## 1. Summary

This document sets the data quality rules for the Silver layer: what is checked, what a failure does, and where in the load each check runs.

- **Rules as data.** Every rule is a row in `ctl_dq_rules` in `sqldb_plt`, applied by `nb_slv_dq_rules` at both load stages. Nothing is hard-coded per table.
- **Three severities.** `reject` stops the run before any write; `quarantine` holds the row back; `warn` loads the row and counts the failure.
- **Two layers of rules.** Five generic rules apply to every Silver table. Table-specific rules come from the data mapping sheet. No check is in both layers.

---

## 2. Where the Checks Run

| Stage | Notebook | Checks | Failed rows go to |
|---|---|---|---|
| **1 Generic load** | `nb_slv_transform_generic`, once per table | Generic rules; and the table rules of a final table. Join input tables get generic rules only | `qtn_<source>_<entity>` — e.g. `qtn_erp_vendtable` |
| **2 Join** | `nb_slv_transform_<entity>`, one per joined table | Generic rules and the final table's rules | `qtn_slv_<entity>` — e.g. `qtn_slv_provider` |

A row quarantined in stage 1 never reaches the join. Each stage reconciles its own counts (DQ14). In stage 2 there is no deduplication, so a business key repeated by the join stops the run (DQ05).

The table's rules reach the notebook in `ctl_metadata`, which the pipeline reads with `usp_ops_get_slv_metadata`.

---

## 3. Rule Severities

| Severity | Effect |
|---|---|
| `reject` | The run stops; nothing is written. The only severity allowed for the batch checks DQ01, DQ05 and DQ14 |
| `quarantine` | The row is held back and written to the quarantine table with the rule and reason |
| `warn` | The row is loaded and the failure is counted |

---

## 4. Generic Rules (All Silver Tables)

Generic rules apply to every Silver table. They are stored in `ctl_dq_rules` with domain `plt` and target `'*'`. The check logic is built into `nb_slv_dq_rules`, which takes the business key and column types from the metadata. A table can switch one off or change its severity with an override row in `ctl_dq_rules`.

| Rule ID | Checks that | Type | Severity | When |
|---|---|---|---|---|
| `DQ01_schema` | Every mapped column is present (names compared without case) | Batch | reject | After reading, before cleansing |
| `DQ02_type_cast` | Each value casts to its Silver type; one rule per non-text column | Row | quarantine | Before the cast |
| `DQ03_key_not_null` | Every business key column has a value | Row | quarantine | Before the cast |
| `DQ05_key_unique` | One row per business key after deduplication; skipped for append tables | Batch | reject | After deduplication |
| `DQ14_reconcile` | Rows read = rows loaded + quarantined + duplicates removed; rows loaded read back from the Delta commit | Batch | reject | After the write |

---

## 5. Table Rules (from Data Mapping Sheet)

Generated from the data mapping sheet into `ctl_dq_rules`, all `warn` severity (the default for these checks).

| Rule ID | From the sheet | Description |
|---|---|---|
| `DQ04_not_null` | Alternate-key (AK) and foreign-key (FK) columns | Column must have a value; applied only on AK and FK columns (not every column — the PK is covered by DQ03) |
| `DQ06_allowed_values` | Allowed-values list from reference codes tab | Column value must be one of the listed codes |
| `DQ07_length` | `varchar(n)` / `char(n)` column definitions | String length must not exceed the defined maximum |
| `DQ07_format` | Email, phone (E.164), 2-letter codes, ISO 3166 alpha-2, upper case, ID length | String must match the specified format pattern |
| `DQ08_range` | `>= n`, `> n`, `Not in the future` | Numeric or date value must be within the specified range |
| `DQ09_cross_field` | `After <field>`, `cannot point to itself`, `Required when <status>`, `min <= max`, foreign-key dependency conditions | Multi-column condition that must hold within the same row |

---

## 6. Additional Rules Not Yet Built

The data mapping sheet identifies rules that are not single-row conditions or that need a decision or a value before they can be built. They are not in `ctl_dq_rules` yet.

| # | Category | Description | What it needs |
|---|---|---|---|
| 1 | Reference exists (DQ10) | A foreign-key column value must exist in the referenced Silver table | New check type: look up the referenced Silver table |
| 2 | Unique beyond the business key | Columns that must be unique across the table (e.g. external IDs, legacy IDs) | New batch check type, like DQ05, on the listed columns |
| 3 | Unique within a subset | One active row per combination of two columns | Batch check with a filter condition |
| 4 | Change rules (DQ12) | `created_on` never changes; `modified_on` only moves forward; insert-only tables never have a row updated | Compare with the current Silver row during the MERGE write |
| 5 | Required at a status | Column required only when the record has reached a specific status | Identify the status code first; then DQ09 row rule |
| 6 | Across rows | No cycles in parent chains; mass balance; no overlapping validity windows | Batch checks in the join stage or in Gold |
| 7 | Across tables | Referenced record must be in a specific state | Join stage or Gold validation |
| 8 | Values not recorded | Specific allowed values not documented yet | Business team must provide the allowed-value list |
| 9 | Application behaviour | Rules enforced by the application layer only | No check needed in Silver |

---

## 7. How Rules Are Applied

```
nb_slv_dq_rules receives ctl_metadata from the pipeline (via usp_ops_get_slv_metadata).
ctl_metadata contains the ctl_dq_rules rows for the target table.

For each row in the incoming DataFrame:

  Row-level checks (DQ02, DQ03, DQ04, DQ06, DQ07, DQ08, DQ09):
    if check fails and severity = quarantine → move row to quarantine table
    if check fails and severity = warn → load row, increment warning count
    if check fails and severity = reject → stop the entire run

  After row-level checks:
    Batch checks (DQ01, DQ05, DQ14):
      if check fails → severity is always reject → run stops

  Quarantine rows written to:
    Stage 1: qtn_<source>_<entity>   (e.g. qtn_erp_account)
    Stage 2: qtn_slv_<entity>        (e.g. qtn_slv_provider)

  Quarantine rows carry:
    batch_id, domain_code, rule_id, rule_description, source_row (as JSON),
    quarantine_ts (UTC), lh_inserted_ts
```

**Quarantine log in `ctl_quarantine_log`:**

```
batch_id      — which batch quarantined these rows
domain_code   — which domain (a, b, plt)
layer         — slv, gld
object        — which table
rule_id       — which rule fired
quarantine_table — where the rows went (qtn_erp_account, etc.)
row_count     — how many rows were held back
```

**After quarantine rows are fixed**, replay the batch in `replay` mode — `pl_orchestrate_<d>` re-reads those Bronze rows, re-applies all DQ rules, and loads the corrected rows into Silver.
