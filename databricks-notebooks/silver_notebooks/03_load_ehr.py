# Databricks notebook source

# MAGIC %md
# MAGIC # 03 Load EHR tables
# MAGIC **Purpose:** run `01_run_silver_table` for `patients`, `encounters`, `conditions`, `medications`, `procedures`, `observations`, in this order.
# MAGIC
# MAGIC **Why this order:** Patients first, then encounters. The four clinical tables reference both. Procedures also repairs corrupted codes using `ops.procedure_code_fixes`.
# MAGIC
# MAGIC **Behavior:** a failed table is recorded and the loop continues. The notebook fails at the end if any table failed, so a Workflow task shows the error.
# MAGIC
# MAGIC **Parameter:** `reset` (`true` is for development only, it rebuilds each table).

# COMMAND ----------

dbutils.widgets.dropdown("reset", "false", ["false", "true"], "Reset (dev only)")
TABLES = ['patients', 'encounters', 'conditions', 'medications', 'procedures', 'observations']
failed = {}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run

# COMMAND ----------

for t in TABLES:
    try:
        dbutils.notebook.run("./01_run_silver_table", 0, {"table_name": t, "reset": dbutils.widgets.get("reset")})
        print(f"OK     {t}")
    except Exception as e:
        failed[t] = str(e)[:300]
        print(f"FAILED {t}")
if failed:
    raise Exception(f"Failed tables: {failed}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check
# MAGIC Open `05_dq_monitoring` to see rule results and quarantined rows.
