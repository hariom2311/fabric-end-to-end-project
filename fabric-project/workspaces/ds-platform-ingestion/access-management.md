# Access Management — DS Platform Ingestion Workspace

## Problem

When `pl_orchestrate_sp` tries to invoke `pl_brz_ingest_sp`, the pipeline fails with:

```
The caller does not have sufficient permissions to access the requested resource
```

This happens because the workspace identity has not been set up or has not been granted the Contributor role on this workspace.

---

## Fix — Follow These Steps

### Step 1 — Open Workspace Settings

1. Open **Platform Ingestion Dev** workspace in the Fabric portal
2. Click the **gear icon** (Workspace settings) in the top-right corner

### Step 2 — Enable the Workspace Identity

1. In Workspace settings, go to the **General** tab
2. Scroll down to **Workspace Identity**
3. If it says "No identity", click **Generate workspace identity**
4. Wait for it to finish — it will show the identity name (same as the workspace name)

### Step 3 — Grant Contributor Access

1. Close the settings panel
2. Click **Manage access** (person icon, top-right of the workspace)
3. Click **+ Add people or groups**
4. In the search box, type the workspace name: `Platform Ingestion Dev`
5. Select the workspace identity from the results
6. Set role to **Contributor**
7. Click **Add**

### Step 4 — Re-run the Pipeline

Go back to `pl_orchestrate_sp` and trigger it again. The `run_bronze` activity inside `if_no_run_in_progress` should now succeed.

---

## Why Contributor

| Role | Can run pipelines / notebooks | Can write to lakehouses |
|---|---|---|
| Viewer | No | No |
| Contributor | Yes | Yes |
| Member | Yes | Yes |

Contributor is the minimum role needed. The workspace identity only needs to execute items and write data — it does not need to manage the workspace.
