# Fabric Naming Convention

---

## Table of Contents
1. [Summary](#1-summary)
2. [Naming Rules](#2-naming-rules)
3. [Standard Codes](#3-standard-codes)
4. [Workspaces](#4-workspaces)
5. [Item Naming — Storage and Configuration](#5-item-naming--storage-and-configuration)
6. [Item Naming — Data Movement and Processing](#6-item-naming--data-movement-and-processing)
7. [Table Naming](#7-table-naming)
8. [Column Naming](#8-column-naming)
9. [Reporting Items](#9-reporting-items)

---

## 1. Summary

This document sets the naming standard for all Microsoft Fabric items in the project. Every item name must be derivable from this document alone. No environment appears in an item name — items are promoted unchanged from Dev to Prod.

---

## 2. Naming Rules

- **Lowercase only**, words separated by underscores (`_`). No spaces or special characters.
- **Item-type prefix first** (`lh_`, `pl_`, `nb_`, `sqldb_`) so items of the same type sort together in the portal.
- **Layer code next** (`brz`, `slv`, `gld`) — each workspace holds more than one layer, so the name must show it.
- **Domain code** (`plt`, `a`, `b`) where the same item exists in more than one domain.
- **Business names**, not technical details (e.g., `customer`, `transportation`, not `tbl001`).
- **No environment in item names.** Environment values come from the Variable Library. Only workspaces, capacities, connections and security groups carry the environment.
- Items that the platform names itself (e.g., the landing lakehouse) keep their system names; code refers to them by ID, not by name.

---

## 3. Standard Codes

| Category | Values | Codes |
|---|---|---|
| Domain | Platform / Domain A / Domain B / Cross-domain (later phase) | plt / a / b / xd |
| Layer | Bronze / Silver / Gold | brz / slv / gld |
| Environment | Development / QA / UAT / Production | dev / qa / uat / prd |
| Workspace suffix | Development / QA / UAT / Production | [Dev] / [QA] / [UAT] / (none) |
| Source system | ERP system / CRM system / HR system | erp / crm / hr |
| Action | Load / cleanse / apply logic / summarise / check / coordinate | ingest / clean / transform / aggregate / reconcile / orchestrate |

---

## 4. Workspaces

Pattern: `DS-<Domain> <Purpose> [<Env>]`

- **DS- prefix** — groups platform Data Services workspaces in the portal.
- **Domain** — most important word first (truncation-safe in the portal).
- **Purpose** — `Ingestion` for the platform workspace; `Data` for domain workspaces.
- **[Env]** — `[Dev]`, `[QA]`, `[UAT]`; no suffix in Prod.

| Dev | QA | UAT | Prod |
|---|---|---|---|
| DS-Platform Ingestion [Dev] | DS-Platform Ingestion [QA] | DS-Platform Ingestion [UAT] | DS-Platform Ingestion |
| DS-Domain A Data [Dev] | DS-Domain A Data [QA] | DS-Domain A Data [UAT] | DS-Domain A Data |
| DS-Domain B Data [Dev] | DS-Domain B Data [QA] | DS-Domain B Data [UAT] | DS-Domain B Data |

---

## 5. Item Naming — Storage and Configuration

| Fabric item | Convention | Example |
|---|---|---|
| Lakehouse | `lh_<layer>_<domain>` | `lh_brz_plt`, `lh_slv_a`, `lh_gld_b`, `lh_landing_plt` |
| Warehouse (future) | `wh_gld_<domain>` | `wh_gld_a` — not built in the foundation phase |
| SQL database | `sqldb_<domain>` | `sqldb_plt` (control database) |
| Lakehouse schema | Bronze: `<source>`; Silver and Gold: default schema `dbo` | `erp.brz_account`; `dbo.slv_a_account` |
| Shortcut | Same name as the source | — |
| Variable Library | `vl_<domain>` | `vl_plt`, `vl_a`, `vl_b` |
| Fabric Environment | `env_<purpose>` | `env_spark_standard` |

---

## 6. Item Naming — Data Movement and Processing

| Fabric item | Convention | Example |
|---|---|---|
| Pipeline | `pl_<layer>_<action>_<object>` | `pl_brz_ingest_erp`, `pl_slv_transform_a`, `pl_gld_transform_b` |
| Orchestration pipeline | `pl_orchestrate_<domain>` | `pl_orchestrate_a`, `pl_orchestrate_b` |
| Notebook | `nb_<layer>_<action>_<entity>`; generic for shared notebooks | `nb_brz_ingest_generic`, `nb_slv_transform_generic`, `nb_gld_transform_dim_customer`, `nb_gld_transform_fact_transportation`, `nb_gld_reconcile` |
| Copy job | `cj_<layer>_<action>_<source>` | `cj_brz_ingest_hr` |
| Dataflow Gen2 | `dfg2_<layer>_<action>_<entity>` | `dfg2_slv_transform_customer` |
| Activator | `act_<domain>_<subject>` | `act_plt_pipeline_monitoring` |
| Connection | `conn_<source>_<env>` | `conn_erp_prd`, `conn_erp_dev` |
| Unit test | `test_<component>_<behaviour>` | `test_brz_ingest_rerun` |

---

## 7. Table Naming

| Table type | Convention | Example |
|---|---|---|
| Bronze | `brz_<source_entity>`, in schema `<source>` | `erp.brz_account` |
| Silver | `slv_<domain>_<business_entity>` | `slv_a_provider`, `slv_b_account` |
| Silver state extension | `slv_<domain>_<entity>[_<state>]` | `slv_a_material`, `slv_a_material_ca` |
| Gold fact | `fact_<business_process>[_<state>]` | `fact_transportation`, `fact_transportation_ca` |
| Gold dimension | `dim_<business_entity>[_<state>]` | `dim_customer`, `dim_customer_ca` |
| Reference | `ref_<business_entity>` | `ref_currency` |
| Quarantine | `qtn_<source>_<entity>` | `qtn_erp_account` |
| Control | `ctl_<name>`, in `sqldb_plt` | `ctl_source_registry`, `ctl_batch`, `ctl_watermark` |
| Conformed (later phase) | `cnf_<entity>` | `cnf_program_year` |
| Mapping (later phase) | `map_<from>_<to>` | `map_a_category_b_material` |

`[ ]` = optional. Use the state code only when a table holds one state's data.

**Control tables in sqldb_plt** (complete list):

```
ctl_source_registry    — one row per source table loaded into Bronze
ctl_column_mapping     — source column → business name and data type
ctl_dq_rules           — quality checks applied before each write
ctl_recon_rule         — reconciliation checks between layers
ctl_batch              — one row per pipeline execution (batch)
ctl_watermark          — where the next batch starts per object and layer
ctl_run_log            — one row per object processed in a batch
ctl_quarantine_log     — pointer to rows held back by quality rules
```

---

## 8. Column Naming

| Column type | Convention | Example |
|---|---|---|
| Business key | `<entity>_id` | `account_id` |
| Surrogate key (Gold) | `<entity>_sk`; unknown row = -1 | `customer_sk` |
| Lineage (every row) | `source_system`, `lh_inserted_ts`, `batch_id`, `correlation_id` | — |
| State and year | `state_code`, `program_year` | `state_code = 'ca'` |
| History (SCD2) | `valid_from`, `valid_to`, `is_current` | `valid_to = 9999-12-31` for the open version |
| Soft delete | `is_deleted` | `is_deleted = 1` |
| Flag | `is_<condition>` | `is_active` |
| Layer timestamps (UTC) | `lh_inserted_ts`, `lh_updated_ts`; format: `MM/DD/YYYY HH:mm:ss +00:00 UTC` | `12/03/2026 14:30:00 +00:00 UTC` |
| Control-table audit | `configured_ts`, `updated_by` | — |

**Timestamp rules:**
- All timestamps stored in Fabric and in the control database are in UTC.
- Format: `MM/DD/YYYY HH:mm:ss +00:00 UTC`, whole seconds (never rounded up — truncate).
- `lh_inserted_ts` is set once on insert and never changes. `lh_updated_ts` changes on every update.
- The source system's own timestamps (`created_on`, `modified_on`) keep their source values in every layer.

---

## 9. Reporting Items

| Fabric item | Convention | Example |
|---|---|---|
| Semantic model | `<domain>_<report_name>_sm` | `a_activity_report_sm` |
| Report | `<domain>_<report_name>` | `a_activity_report` |
| Dashboard | `<domain>_<state>_<subject>_dashboard` | `a_ca_operations_dashboard` |
| Power BI app | `<domain>_<subject>_app` | `b_operations_app` |
