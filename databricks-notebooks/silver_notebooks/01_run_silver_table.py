# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 Run silver for one table
# MAGIC **Purpose:** load one bronze table into `hdp_dev.silver` with the DQ framework. This is the notebook the group notebooks (02 to 04) call.
# MAGIC
# MAGIC **Flow:** Auto Loader reads new bronze files, then each batch is: clean and type, optional table hook, DQ rules, quarantine, MERGE into silver.
# MAGIC
# MAGIC **Parameters**
# MAGIC - `table_name`: a value from `hdp_dev.ops.silver_table_config` (for example `patients`)
# MAGIC - `reset`: `true` drops the silver table, checkpoint, schema folder and this table's DQ rows (development only)
# MAGIC
# MAGIC **First use:** run this by itself for `organizations`, check `05_dq_monitoring`, then move on to the group notebooks.
# MAGIC
# MAGIC **Requires:** the `dq_framework` folder sits next to this notebook.

# COMMAND ----------

import os, sys
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.append("/Workspace" + os.path.dirname(nb_path))
from dq_framework.runner import run_table

dbutils.widgets.text("table_name", "", "Table name")
dbutils.widgets.dropdown("reset", "false", ["false", "true"], "Reset (dev only)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run

# COMMAND ----------

table = dbutils.widgets.get("table_name")
assert table, "Set the table_name widget"
run_id = run_table(spark, dbutils, table, reset=dbutils.widgets.get("reset") == "true")
dbutils.notebook.exit(run_id)
