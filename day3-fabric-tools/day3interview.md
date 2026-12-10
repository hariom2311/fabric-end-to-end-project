# Day 3 — Interview Q&A

---

**Q1. What is Dataflow Gen2 and how is it different from Gen1?**

Dataflow Gen2 is a visual, low-code ETL tool inside Microsoft Fabric built on the Power Query engine. The key differences from Gen1: Gen2 can write its output to Fabric destinations (Lakehouse, Warehouse, KQL Database), it can be called from a Data Pipeline as an activity, and it has a Staging Lakehouse for spilling intermediate data. Gen1 is a Power BI feature that only feeds into Power BI Datasets and cannot be orchestrated from a Pipeline.

---

**Q2. When would you choose Dataflow Gen2 over a PySpark Notebook?**

Dataflow Gen2 is the right choice when: the person doing the work is an analyst rather than an engineer, the transforms are simple (rename, filter, type cast, pivot, merge two queries), and the source is one of the 100+ Power Query connectors. A Notebook is the right choice when you need Delta MERGE/upsert, window functions, complex business logic, Python libraries, or precise control over the Delta log. If you need MERGE in Dataflow Gen2, you can't — that always goes to a Notebook.

---

**Q3. What are the two output modes in Dataflow Gen2 and what does each do to the Delta table?**

Replace drops the existing table and recreates it from scratch on every refresh — suitable for small reference tables that are fully loaded each time. Append adds new rows to the existing table without touching existing rows — suitable for log-style or event data where history must be preserved. There is no MERGE option; for upsert patterns you need a Notebook with Delta MERGE.

---

**Q4. What is the role of a Data Pipeline in Fabric and how does it relate to Notebooks and Dataflows?**

A Data Pipeline is the orchestration layer. It does not transform data itself — it calls the tools that do. It sequences activities (Copy, Notebook, Dataflow, Stored Procedure), handles retries and timeouts per activity, branches on success or failure, and runs on a schedule. A Notebook handles transformation logic; a Dataflow Gen2 handles visual ETL; a Pipeline ties them together and runs them in the right order at the right time.

---

**Q5. What is a Shortcut in OneLake and when would you use it instead of a Copy Activity?**

A Shortcut is a virtual pointer inside OneLake that makes external data appear as a local folder or table without copying it. You use a Shortcut when: the source data already exists in ADLS Gen2, S3, GCS, or another Fabric Lakehouse and you want zero-copy, always-current access; the data is owned by another team and you don't want to maintain a sync job; or you need to share a Delta table across Fabric workspaces without duplicating storage. You use a Copy Activity instead when you need to apply transformations during ingestion, write as append-only Bronze, or the source is a database or API that cannot be shortcutted.

---

**Q6. What is the difference between placing a Shortcut in Tables/ versus Files/ in a Lakehouse?**

A Shortcut in `Files/` is treated as a raw file path — Spark can read it but it does not appear in the SQL Endpoint and Power BI cannot use it as a Direct Lake source. A Shortcut in `Tables/` pointing to Delta Lake files is registered as a Delta table — it appears in the SQL Endpoint, can be queried with T-SQL, and Power BI can use it as a Direct Lake source. The data never moves in either case; the difference is only in how Fabric exposes it.

---

**Q7. How do you pass today's date dynamically to a Notebook from a Data Pipeline?**

In the Notebook Activity → Settings → Base parameters, add a parameter (e.g., `load_date`) and set its value to the pipeline expression `@formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd')`. In the Notebook, the parameter cell must have a variable named `load_date` with a default value — Fabric overrides this with the pipeline-supplied value at runtime.

---

**Q8. What is OneLake File Explorer and what are its limitations?**

OneLake File Explorer is a Windows desktop application that mounts your Fabric OneLake as a local drive (like OneDrive). You can browse Lakehouses, drag and drop files to upload them, and download Parquet files for local inspection. Its limitations: it only gives file-level access — Delta tables appear as folders of Parquet files, not as queryable tables; it has no scheduling, no transformation, and no orchestration capability; and it only works on Windows.

---

**Q9. A pipeline Copy Activity copied 0 rows. How do you prevent the downstream Notebook from running?**

Add an **If Condition activity** between the Copy Activity and the Notebook Activity. Set the expression to `@greater(activity('Copy_orders').output.rowsCopied, 0)`. In the True branch, place the Notebook Activity. In the False branch, optionally place a Web activity to log or alert. The Notebook only runs when the condition is true.

---

**Q10. What pipeline expression gives you the number of rows written by a Dataflow Gen2 activity named `DF_load_customers`?**

`@activity('DF_load_customers').output.rowsWritten`

This is available after the Dataflow activity completes and can be used in downstream If Condition expressions or passed as a parameter to a Notebook for logging.

---

**Q11. Can a Dataflow Gen2 read from a Fabric Lakehouse as a source?**

Yes. In the Power Query editor, choose the Lakehouse connector, authenticate with your Fabric account, navigate to the workspace and Lakehouse, and select a table or file path. This is useful for joining a Lakehouse table with an external source in a single Dataflow — for example, enriching an ADLS file with a reference table that already lives in the Silver Lakehouse.
