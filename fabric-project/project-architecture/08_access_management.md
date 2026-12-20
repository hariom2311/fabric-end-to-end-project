# Access Management

---

## Why Access Management Matters in Fabric Pipelines

Microsoft Fabric pipelines run under an identity. When a pipeline calls another pipeline, a notebook, or a lakehouse, Fabric checks whether that identity has permission on the target resource. If not, the activity fails with:

```
The caller does not have sufficient permissions to access the requested resource
```

This error is **not a code bug** — it is a permissions gap. The fix is always at the workspace or item level, not in the pipeline definition.

---

## Workspace Identity

Every Fabric workspace has a **Workspace Identity** — a managed service principal automatically provisioned by Fabric. It has the same name as the workspace and acts as the runtime identity for pipelines running inside that workspace.

**Key facts:**

- It is not a user account — it cannot log in interactively
- It is created automatically; you do not need to register it in Entra ID
- It is used when a pipeline runs on a schedule or is triggered by another pipeline (not by a human clicking Run)
- Without explicit role assignment, the workspace identity has **no access** to anything — not even other items in the same workspace

---

## Step-by-Step: Enable Pipeline-to-Pipeline Calls Within the Same Workspace

This is the most common setup required before an orchestration pipeline (e.g. `pl_orchestrate_sp`) can invoke a child pipeline (e.g. `pl_brz_ingest_sp`) or a notebook.

### Step 1 — Enable the Workspace Identity

1. Open the workspace in the Fabric portal
2. Click **Workspace settings** (top right, gear icon)
3. Go to **General** tab
4. Scroll to **Workspace Identity**
5. If it shows "No identity", click **Generate workspace identity**
6. Wait for it to provision — it will show the identity name (same as the workspace name)

> This step only needs to be done once per workspace. Once provisioned, the identity persists.

### Step 2 — Grant Contributor Role to the Workspace Identity

After the identity is provisioned, grant it access to the workspace itself:

1. In the workspace, click **Manage access** (top right, person icon)
2. Click **+ Add people or groups**
3. In the search box, type the **exact workspace name** (e.g. `Platform Ingestion Dev`)
4. The workspace identity will appear in the results — select it
5. Set the role to **Contributor**
6. Click **Add**

> **Why Contributor and not Member or Admin?**
> Contributor allows the identity to read and write items (run notebooks, write to lakehouses, trigger pipelines). Member and Admin are broader than needed. Viewer is insufficient — it cannot execute notebooks or write data.

### Step 3 — Verify

Re-run the pipeline that was failing. The `lkp_running_guard` lookup and downstream `run_bronze` / notebook activities should now succeed.

---

## Cross-Workspace Calls

If a pipeline in **Workspace A** calls a notebook or pipeline in **Workspace B**, the workspace identity of Workspace A must be granted **Contributor** on **Workspace B** as well.

**Example:**
- `pl_orchestrate_sp` lives in `Platform Ingestion Dev`
- It calls `nb_slv_transform_sp` which lives in `Service Provider Dev`

Steps:
1. Go to **Service Provider Dev → Manage access**
2. Add the identity of `Platform Ingestion Dev` workspace with **Contributor** role

Repeat for every workspace that holds items the calling pipeline needs to reach.

---

## Role Reference

| Role | Can read items | Can execute notebooks / pipelines | Can write to lakehouses | Can manage access |
|---|---|---|---|---|
| Viewer | Yes | No | No | No |
| Contributor | Yes | Yes | Yes | No |
| Member | Yes | Yes | Yes | Yes (limited) |
| Admin | Yes | Yes | Yes | Yes (full) |

For pipeline runtime identities, **Contributor is the correct minimum role**. Never grant Admin to a workspace identity unless there is an explicit operational reason.

---

## Common Errors and Fixes

| Error | Likely cause | Fix |
|---|---|---|
| `The caller does not have sufficient permissions to access the requested resource` | Workspace identity not granted Contributor on the workspace | Steps 1–2 above |
| `Notebook activity failed — access denied on lakehouse` | Pipeline identity cannot write to the target lakehouse (different workspace) | Grant Contributor on the target workspace to the calling workspace identity |
| `Lookup activity failed — cannot query sqldb_plt` | Pipeline identity not in the SQL database's allowed callers | Add the workspace identity as a user in `sqldb_plt` or grant workspace Contributor |
| `Pipeline invocation failed — resource not found` | Called pipeline is in a different workspace with no cross-workspace access | Grant Contributor on the target workspace |

---

## Rule of Thumb

> Before invoking one pipeline from another — whether in the same workspace or across workspaces — always:
> 1. Enable the workspace identity on the **calling** workspace
> 2. Grant that identity **Contributor** on every workspace it needs to reach

Do this as part of workspace setup, before writing a single pipeline. It takes two minutes and prevents the entire class of "insufficient permissions" failures at runtime.
