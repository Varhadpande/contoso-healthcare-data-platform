# Databricks notebook source

# MAGIC %md
# MAGIC # 04 Load claims
# MAGIC **Purpose:** run `01_run_silver_table` for `claims`, in this order.
# MAGIC
# MAGIC **Why this order:** Claims reference patients and providers, so run it after 02 and 03.
# MAGIC
# MAGIC **Behavior:** a failed table is recorded and the loop continues. The notebook fails at the end if any table failed, so a Workflow task shows the error.
# MAGIC
# MAGIC **Parameter:** `reset` (`true` is for development only, it rebuilds each table).

# COMMAND ----------

dbutils.widgets.dropdown("reset", "false", ["false", "true"], "Reset (dev only)")
TABLES = ['claims']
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
