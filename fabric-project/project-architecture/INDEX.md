# Project Architecture — Document Index

This folder contains the core architecture documents for the Microsoft Fabric data platform project. All documents are written in a generic style — no client names, product names or personal names appear in these files.

---

## Documents

| # | Document | What it covers |
|---|---|---|
| 01 | [Overall Architecture](01_overall_architecture.md) | End-to-end platform design: workspaces, domains, data flow, environment model, Gold layer decision (Lakehouse vs Warehouse), key design decisions |
| 02 | [Naming Convention](02_naming_convention.md) | All item, table, column and workspace naming rules; standard codes for layer, domain, environment, action |
| 03 | [Pipeline Structure](03_pipeline_structure.md) | Which pipelines exist, what each one does, orchestration flow, Bronze / Silver / Gold layer-by-layer steps, write patterns, re-run behaviour |
| 04 | [Incremental Load Strategy](04_incremental_load_strategy.md) | How data moves incrementally from the landing area through Bronze, Silver and Gold; watermarks; the 5-minute overlap approach; audit timestamps; failure and re-run handling |
| 05 | [Data Quality Rules](05_data_quality_rules.md) | Silver layer DQ rules: generic rules (DQ01–DQ14), table-specific rules, severities (reject / quarantine / warn), where checks run, additional rules not yet built |
| 06 | [Git Repo Structure and Branching Policy](06_github_repo_structure.md) | Repository folder structure, workspace folders, branch model (dev-ds / main / feature / hotfix), branch protection, developer workflow, release process, CI/CD pipeline stages |
| 07 | [Metadata and Control Tables](07_metadata_control_tables.md) | Control table catalogue (ctl_source_registry, ctl_batch, ctl_watermark, etc.), lineage columns, batch identifiers, stored procedures, how pipelines use the control tables |
| 08 | [Access Management](08_access_management.md) | Workspace identity setup, granting Contributor role before pipeline-to-pipeline calls, cross-workspace access, role reference, common permission errors and fixes |

---

## Quick Reference

### Workspace names

| Environment | Platform | Domain A | Domain B |
|---|---|---|---|
| Dev | DS-Platform Ingestion [Dev] | DS-Domain A Data [Dev] | DS-Domain B Data [Dev] |
| QA | DS-Platform Ingestion [QA] | DS-Domain A Data [QA] | DS-Domain B Data [QA] |
| UAT | DS-Platform Ingestion [UAT] | DS-Domain A Data [UAT] | DS-Domain B Data [UAT] |
| Prod | DS-Platform Ingestion | DS-Domain A Data | DS-Domain B Data |

### Layer codes

| Code | Layer |
|---|---|
| `brz` | Bronze — raw, append-only, full history |
| `slv` | Silver — cleaned, typed, historical |
| `gld` | Gold — star schema, Direct Lake models |
| `plt` | Platform — orchestration and control |

### Key items at a glance

| Item | Location | What it does |
|---|---|---|
| `lh_landing_plt` | DS-Platform Ingestion | Read-only landing lakehouse from the source sync |
| `lh_brz_plt` | DS-Platform Ingestion | Bronze lakehouse with schema `a` and schema `b` |
| `sqldb_plt` | DS-Platform Ingestion | Central control database (all `ctl_` tables) |
| `pl_orchestrate_a` | DS-Platform Ingestion | Orchestrates Bronze → Silver → Gold → model refresh for domain A |
| `pl_orchestrate_b` | DS-Platform Ingestion | Orchestrates Bronze → Silver → Gold → model refresh for domain B |
| `nb_brz_ingest_generic` | DS-Platform Ingestion | Generic notebook for all Bronze ingestion |
| `nb_slv_transform_generic` | DS-Domain A/B Data | Generic notebook for all Silver transformation |
| `lh_gld_a` / `lh_gld_b` | DS-Domain A/B Data | Gold lakehouses with Direct Lake semantic models |
