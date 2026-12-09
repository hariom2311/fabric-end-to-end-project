# Overall Platform Architecture

---

## Table of Contents
1. [Summary](#1-summary)
2. [Platform Overview](#2-platform-overview)
3. [Workspaces and Domains](#3-workspaces-and-domains)
4. [Data Flow — End to End](#4-data-flow--end-to-end)
5. [Environments](#5-environments)
6. [Gold Layer: Lakehouse vs Warehouse](#6-gold-layer-lakehouse-vs-warehouse)
7. [Key Design Decisions](#7-key-design-decisions)

---

## 1. Summary

The platform lands source system data into an append-only Bronze lakehouse, splits it by domain, and each domain independently builds Silver (cleaned, historical) and Gold (star schema, reporting) in its own workspace. Each domain has its own orchestration pipeline on a short-interval schedule. Near-real-time Power BI reports are served via Direct Lake on the Gold lakehouses.

| At a glance | What it means |
|---|---|
| One landing area | Source data arrives in a single landing lakehouse managed by the source system's sync mechanism |
| Bronze split by domain | The landing data is copied into domain-specific schemas in Bronze; each domain's rows go to its own schema |
| One schedule per domain | Each domain's orchestration pipeline runs Bronze, Silver, Gold and model refresh in sequence |
| Nothing new, no work | A run that finds no new data ends as SKIPPED without starting compute |
| Generic notebooks | One generic notebook handles ingestion for all source tables; one generic notebook handles Silver transforms; Gold follows a dimension-then-fact pattern |
| Same item in every environment | Environment values come from a Variable Library; items are promoted unchanged from Dev to Prod |

---

## 2. Platform Overview

```
Source System (ERP / CRM / Cloud App)
        |
        | (managed sync — no custom extraction)
        ▼
Landing Lakehouse (lh_landing_plt)
  Read-only shortcuts from the sync layer
        |
        ▼
  DS-Platform Ingestion workspace
  ┌────────────────────────────────────────────────┐
  │  Bronze Lakehouse (lh_brz_plt)                 │
  │  Schema: domain_a  |  Schema: domain_b         │
  │  (append-only, full history, all source cols)  │
  │  Control DB (sqldb_plt)                        │
  │  Orchestration Pipelines (pl_orchestrate_*)    │
  └────────────────────────────────────────────────┘
        |                        |
        ▼                        ▼
DS-Domain A workspace    DS-Domain B workspace
  lh_slv_a                 lh_slv_b
  lh_gld_a                 lh_gld_b
  Semantic models          Semantic models
  Reports / Apps           Reports / Apps
```

---

## 3. Workspaces and Domains

Three workspaces per environment, 12 workspaces in total across Dev, QA, UAT and Prod.

| Workspace | Domain code | Main items |
|---|---|---|
| DS-Platform Ingestion | plt | lh_landing_plt, lh_brz_plt, sqldb_plt, vl_plt, pl_orchestrate_a, pl_orchestrate_b, pl_brz_ingest_source, nb_brz_ingest_generic |
| DS-Domain A Data | a | lh_slv_a, lh_gld_a, vl_a, pl_slv_transform_a, pl_gld_transform_a, nb_slv_transform_generic, nb_gld_transform_*, semantic models, reports, app |
| DS-Domain B Data | b | lh_slv_b, lh_gld_b, vl_b, pl_slv_transform_b, pl_gld_transform_b, nb_slv_transform_generic, nb_gld_transform_*, semantic models, reports, app |

Workspace naming pattern: `DS-<Domain> <Purpose> [<Env>]`

| Dev | QA | UAT | Prod |
|---|---|---|---|
| DS-Platform Ingestion [Dev] | DS-Platform Ingestion [QA] | DS-Platform Ingestion [UAT] | DS-Platform Ingestion |
| DS-Domain A Data [Dev] | DS-Domain A Data [QA] | DS-Domain A Data [UAT] | DS-Domain A Data |
| DS-Domain B Data [Dev] | DS-Domain B Data [QA] | DS-Domain B Data [UAT] | DS-Domain B Data |

---

## 4. Data Flow — End to End

```
Source System
    |
    | (managed sync)
    ▼
lh_landing_plt  ← read-only shortcuts, current state only
    |
    | nb_brz_ingest_generic
    | (append rows passing domain row filter)
    ▼
lh_brz_plt
  schema_a.brz_<entity>   ← domain A rows only
  schema_b.brz_<entity>   ← domain B rows only
    |                           |
    | (pl_orchestrate_a)        | (pl_orchestrate_b)
    ▼                           ▼
lh_slv_a                   lh_slv_b
  dbo.slv_a_<entity>         dbo.slv_b_<entity>
    |                           |
    ▼                           ▼
lh_gld_a                   lh_gld_b
  dbo.dim_<entity>             dbo.dim_<entity>
  dbo.fact_<process>           dbo.fact_<process>
    |                           |
    ▼                           ▼
Semantic model (Direct Lake)  Semantic model (Direct Lake)
    |
    ▼
Power BI Reports / App
```

Each layer reads only **committed** output from the layer above. A run that finds nothing new ends as SKIPPED without starting a Spark cluster.

---

## 5. Environments

| Environment | Suffix | Runs on | Git connection |
|---|---|---|---|
| Dev | [Dev] | Non-production capacity | Connected to main/dev branch |
| QA | [QA] | Non-production capacity | None — deployed by pipeline |
| UAT | [UAT] | Non-production capacity | None — deployed by pipeline |
| Prod | (none) | Production capacity | None — deployed by pipeline |

- Items carry **no environment name**. The same item definition deploys to all four environments.
- Environment-specific values (workspace IDs, connection references) live in the **Variable Library** (`vl_<domain>`), not in item code.
- Only Dev workspaces are connected to Git. QA, UAT and Prod are changed only by the deployment pipeline.

---

## 6. Gold Layer: Lakehouse vs Warehouse

**Decision: use a Lakehouse for Gold in every domain** (`lh_gld_a`, `lh_gld_b`).

| Aspect | Lakehouse Gold (chosen) | Warehouse Gold |
|---|---|---|
| Build language | Spark notebooks (same as Silver) | T-SQL: stored procedures, MERGE |
| Row-level security | OneLake security — travels with data through shortcuts | SQL RLS — applied only inside the warehouse; shortcuts bypass it |
| Shared through shortcuts | Security travels with the data | Shortcuts expose full warehouse data |
| OneLake security | Supported | Not supported |
| Direct Lake | Works without fallback | Falls back to DirectQuery or cannot use row-level security |
| Multi-table transactions | No; each Delta table commits separately | Yes, with snapshot isolation |
| Maintenance | Manual OPTIMIZE + VACUUM | Automatic |
| Git | Metadata only; tables defined in notebook code | Database project (preview) |

**Key reason:** row-level security (access control by state/region) must travel with the data through shortcuts. Warehouse SQL security does not carry through shortcuts. Lakehouse OneLake security does.

**Consistency without multi-table transactions:** disable automatic Direct Lake model refresh and refresh the model only after the Gold batch commits in the control database. Direct Lake reads Delta tables as of the last framing operation.

---

## 7. Key Design Decisions

| Decision | What was chosen | Why |
|---|---|---|
| Bronze is a physical copy | Append-only Delta in lh_brz_plt | The landing layer holds only current state; Bronze keeps full history for reprocessing |
| Bronze split by domain | One schema per domain in lh_brz_plt | Domains never share data; each reads only its own rows; OneLake security enforces this |
| No master orchestration pipeline | One pl_orchestrate_* per domain | Domains own their pipelines; a failure in one domain does not affect the other |
| Gold as a lakehouse | lh_gld_a, lh_gld_b | OneLake security travels with data through shortcuts; warehouse SQL security does not |
| Central control database | One sqldb_plt in DS-Platform Ingestion | One place to look; all domains write to it with their own domain code |
| Metadata-driven loads | Generic notebooks read control tables | Adding a source table is a metadata change, not a new notebook |
| No environment in item names | Items promoted unchanged | Environment values come from the Variable Library |
