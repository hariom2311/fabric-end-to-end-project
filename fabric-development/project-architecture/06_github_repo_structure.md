# Git Repository Structure and Branching Policy

---

## Table of Contents
1. [Summary](#1-summary)
2. [Repository Structure](#2-repository-structure)
3. [Workspace Folders and Item Names](#3-workspace-folders-and-item-names)
4. [Branches and Environments](#4-branches-and-environments)
5. [Branch Protection Rules](#5-branch-protection-rules)
6. [Developer Workflow](#6-developer-workflow)
7. [Release to QA, UAT and Prod](#7-release-to-qa-uat-and-prod)
8. [Hotfix Process](#8-hotfix-process)
9. [Pull Request Standards](#9-pull-request-standards)
10. [CI/CD Pipeline Stages](#10-cicd-pipeline-stages)
11. [What is Deployed vs What is Set Up Once](#11-what-is-deployed-vs-what-is-set-up-once)

---

## 1. Summary

The repository holds all Microsoft Fabric items for the platform. One long-lived integration branch (`dev-ds`) is connected to the Dev workspaces. `main` is the deployment source — the CI/CD pipeline builds once from `main` and deploys the same artifact to QA, UAT and Prod with an approval before each environment. No environment appears in item names.

```
dev-ds branch  ←─────── feature/bugfix branches (squash merge)
    |
    | release PR (merge, no fast-forward)
    ▼
main branch  ──► Build once ──► Deploy QA ──► (approval) ──► Deploy UAT ──► (approval) ──► Deploy Prod
```

---

## 2. Repository Structure

```
repo-root/
  ├── workspaces/                ← one subfolder per Fabric workspace
  │     ├── ds-platform-ingestion/
  │     ├── ds-domain-a-data/
  │     └── ds-domain-b-data/
  ├── deploy/                    ← deployment scripts and config
  │     ├── deploy_fabric.py     ← fabric-cicd deployment script
  │     ├── parameter.yml        ← ID/connection swaps between environments
  │     └── config/
  │           ├── qa.yml
  │           ├── uat.yml
  │           └── prd.yml
  ├── azure-pipelines/           ← CI/CD pipeline definitions
  │     ├── ci-validate.yml      ← runs on PR into main
  │     ├── cd-deploy.yml        ← runs after merge to main
  │     └── templates/
  │           └── deploy-workspace.yml
  └── tests/                     ← unit tests
        └── test_<component>_<behaviour>.py
```

| Folder | Contents | Notes |
|---|---|---|
| `workspaces/` | One subfolder per Fabric workspace, each holding the item folders that Fabric Git integration writes | Commit from the Dev workspace; do not hand-edit item definitions |
| `deploy/` | `deploy_fabric.py` (fabric-cicd), `parameter.yml`, and `config/qa.yml`, `uat.yml`, `prd.yml` | `config/<env>.yml` names the target workspaces; `parameter.yml` swaps IDs and connections |
| `azure-pipelines/` | `ci-validate.yml`, `cd-deploy.yml` and templates | `ci-validate.yml` runs on pull requests to `main`; `cd-deploy.yml` runs after a merge to `main` |
| `tests/` | Unit tests named `test_<component>_<behaviour>` | Run by `ci-validate.yml` |

---

## 3. Workspace Folders and Item Names

Fabric Git integration writes each item to its own folder named `<item_name>.<ItemType>`. Item names carry no environment suffix.

### ds-platform-ingestion

```
workspaces/ds-platform-ingestion/
  lh_landing_plt.Lakehouse/          ← read-only landing lakehouse
  lh_brz_plt.Lakehouse/              ← Bronze lakehouse (schemas: a, b)
  sqldb_plt.SQLDatabase/             ← control database
  vl_plt.VariableLibrary/            ← Variable Library
  pl_orchestrate_a.DataPipeline/     ← domain A orchestration
  pl_orchestrate_b.DataPipeline/     ← domain B orchestration
  pl_brz_ingest_source.DataPipeline/ ← Bronze ingestion
  nb_brz_ingest_generic.Notebook/    ← generic Bronze notebook
  env_spark_standard.Environment/    ← Spark environment
  act_plt_pipeline_monitoring.Reflex/ ← monitoring activator
```

### ds-domain-a-data

```
workspaces/ds-domain-a-data/
  lh_slv_a.Lakehouse/                ← Silver lakehouse
  lh_gld_a.Lakehouse/                ← Gold lakehouse
  vl_a.VariableLibrary/              ← Variable Library
  pl_slv_transform_a.DataPipeline/   ← Silver pipeline
  pl_gld_transform_a.DataPipeline/   ← Gold pipeline
  nb_slv_transform_generic.Notebook/ ← generic Silver notebook
  nb_slv_dq_rules.Notebook/          ← DQ rules notebook
  nb_slv_transform_<entity>.Notebook/ ← one per joined Silver table
  nb_gld_transform_dim_<entity>.Notebook/
  nb_gld_transform_fact_<process>.Notebook/
  nb_gld_reconcile.Notebook/
  a_<report_name>_sm.SemanticModel/  ← Direct Lake semantic models
  a_<report_name>.Report/            ← reports
  a_<subject>_app.App/               ← Power BI app
```

### ds-domain-b-data

Same layout as `ds-domain-a-data` with the `b` code.

---

## 4. Branches and Environments

| Branch | Created from | Merges into | Connected to | Deployment |
|---|---|---|---|---|
| `main` | — | — | Nothing | CI/CD → QA → UAT → Prod |
| `dev-ds` | `main` (once) | `main` (release PR) | Dev workspaces | None; Dev lead runs Update all |
| `feature/<id>-<name>` | `dev-ds` | `dev-ds` | Optional feature workspace | None |
| `bugfix/<id>-<name>` | `dev-ds` | `dev-ds` | Optional feature workspace | None |
| `release/<yyyy.mm.dd>` | `dev-ds` | `main` | Nothing | Only to hold back part of dev |
| `hotfix/<id>-<name>` | `main` | `main`, then back-merge | Optional feature workspace | Through `main` pipeline |

| Environment | Workspaces | Fed from | How changes arrive |
|---|---|---|---|
| Dev | DS-Platform Ingestion, DS-Domain A Data, DS-Domain B Data [Dev] | `dev-ds` | Fabric Git integration (Update all) |
| QA | Same three workspaces [QA] | `main` | Stage `Deploy_QA` |
| UAT | Same three workspaces [UAT] | `main` | Stage `Deploy_UAT`, after approval |
| Prod | Same three workspaces (no suffix) | `main` | Stage `Deploy_Prod`, after approval |

**Branch naming rules:**
- Lowercase, hyphens, start with the work item number, short name ≤ 30 characters.
- Example: `feature/4512-brz-overlap-param`
- A feature or bugfix branch covers one work item and merges within 3–5 working days.
- `main` must never be connected to a Fabric workspace.

---

## 5. Branch Protection Rules

| Policy | `dev-ds` | `main` |
|---|---|---|
| Direct push | Blocked | Blocked |
| Minimum reviewers | 1 other developer | 2: Dev lead + 1 other developer |
| Author can approve own PR | No | No |
| Reset votes on new push | Yes | Yes |
| Linked work item | Required | Required |
| All comments resolved | Required | Required |
| Build validation | Optional lint/item-format check | Required: `ci-validate` must pass |
| Merge type allowed | Squash merge | Merge (no fast-forward) only |
| Delete source branch after merge | Yes | Yes (never `dev-ds`) |
| Bypass policies | Nobody | Nobody (audited break-glass only) |

**Why no squash merge to `main`:**
A squash merge gives `main` commits that `dev-ds` does not have, so the next release PR shows old changes again and raises false conflicts.

---

## 6. Developer Workflow

```
1. Create branch
     feature/<work-item>-<short-name> from latest dev-ds

2. Build and test
     In a personal feature workspace connected to the branch
     OR in a local VS Code clone (SQL, notebook source, parameter.yml)
     Commit small and often; include the work item number in commit messages

3. Prepare and open the PR
     Merge the latest dev-ds into the branch
     Resolve conflicts
     Run the changed item once successfully
     Open a PR into dev-ds with the work item linked and a reviewer assigned

4. Review
     Another developer reviews against the reviewer checklist (section 9)
     Reviewer votes

5. Complete the PR
     Squash merge; delete source branch

6. Update Dev
     Dev lead selects "Update all" in each affected Dev workspace
     If Fabric reports a conflict, the Git version wins

7. Verify in Dev
     Run the changed pipeline or notebook once
     Check the control tables show success (ctl_batch status = COMMITTED)

8. Clean up
     Delete the feature workspace
```

**Development rules:**
- Changes must not be committed from the Dev workspace Source control panel directly to `dev-ds`.
- The author must merge the latest `dev-ds` into the feature branch and run the changed item before requesting review.
- The Dev lead must run "Update all" in the affected Dev workspaces on the same day a PR is merged.

---

## 7. Release to QA, UAT and Prod

```
1. Freeze the scope
     Dev lead confirms each work item is merged, synced to Dev and verified
     Unfinished work is reverted or held in a release/<yyyy.mm.dd> branch

2. Open the release PR from dev-ds to main
     List the work items and QA test cases

3. Approve
     Dev lead + one other developer
     ci-validate must pass

4. Complete with merge (no fast-forward)
     Do not squash; do not delete dev-ds

5. Monitor the pipeline
     Build artifact created → Deploy_QA runs → QA regression suite runs

6. Approve UAT, then Prod
     In the CI/CD environment approval gate; logged against the run

7. Close the release
     Tag the main commit rel-<yyyy.mm.dd>
     Close the work items and publish the release note
```

---

## 8. Hotfix Process

A hotfix is only for a critical production defect that cannot wait for the next release.

```
1. Log the defect as a work item
   Dev lead and release manager agree a hotfix is needed

2. Create hotfix/<work-item>-<short-name> from main
   (Never from dev-ds — dev-ds may hold work not ready for Prod)

3. Fix and test on the hotfix branch in a feature workspace

4. Open a PR into main
   Dev lead + one other developer approve
   ci-validate must pass

5. Merge (no fast-forward)
   Pipeline runs: Build → QA → UAT → Prod
   Approvers act the same day

6. Back-merge PR from main into dev-ds (same day)
   Resolve conflicts in favour of the fix

7. Dev lead runs Update all in Dev workspaces

8. Close the work item, delete the hotfix branch and feature workspace
   Record the incident
```

---

## 9. Pull Request Standards

**PR title format:** `<work-item> <type>: <what changes>`
Example: `4512 feat: add overlap_minutes to Bronze read window`

**PR description must include:**
- What changed and why
- Fabric items and workspaces touched
- How it was tested
- Any `parameter.yml` or Variable Library change

**Reviewer checklist:**

| # | Check |
|---|---|
| 1 | Only the items named in the work item changed; no stray item files |
| 2 | Item and table names follow the naming convention (`lh_`, `pl_`, `nb_`, `sqldb_`, `ctl_`, etc.) |
| 3 | No workspace IDs, connection strings, secrets or environment-specific values hard-coded |
| 4 | Notebooks have no committed output cells and no personal lakehouse pinned as default |
| 5 | Pipelines and notebooks write run status to the control tables as the pipeline structure requires |
| 6 | SQL changes in `sqldb_plt` are re-runnable (`CREATE OR ALTER`, `IF NOT EXISTS`) |
| 7 | Bronze, Silver or Gold schema changes are additive or include a migration note |
| 8 | The change ran once successfully in Dev or a feature workspace |
| 9 | Release PR to `main`: `ci-validate` passed and QA has agreed the scope |

---

## 10. CI/CD Pipeline Stages

| Stage | Runs when | What it does |
|---|---|---|
| `ci-validate.yml` | PR into `main` | Checks item folder structure, `parameter.yml` syntax and naming convention; fails the PR on error |
| Build | Merge into `main` | Packages repository folders into one pipeline artifact |
| `Deploy_QA` | After Build | Deploys the artifact to the three QA workspaces; triggers QA regression suite |
| Approval gate QA | After `Deploy_QA` passes | Approval by release manager after QA sign-off |
| `Deploy_UAT` | After QA approval | Deploys to UAT workspaces |
| Approval gate UAT | After `Deploy_UAT` | Approval by named approver |
| `Deploy_Prod` | After UAT approval | Deploys to Prod workspaces; smoke check runs |

**Deployment identity:**
- One app registration per environment with workload identity federation (no secret).
- Each app registration is a Contributor on that environment's three workspaces.
- The Prod identity is used only by `Deploy_Prod`.
- Agents: one self-hosted Linux agent per environment (outbound port 443 only).

---

## 11. What is Deployed vs What is Set Up Once

| Deployed from `main` | Set up once per environment (not deployed) |
|---|---|
| Pipelines, notebooks, lakehouse definitions, semantic models, reports, Variable Library | Connections and gateways |
| SQL objects in `sqldb_plt` (scripts run by the deploy stage) | Workspace identity and its permissions |
| Environment-specific values via `parameter.yml` | Link to the landing area and the landing lakehouse |
| | Managed private endpoints, capacity assignment, workspace roles |
