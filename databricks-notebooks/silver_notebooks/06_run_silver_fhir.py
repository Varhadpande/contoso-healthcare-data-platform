# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 Run silver for FHIR bundles
# MAGIC **Purpose:** load FHIR bundle files (`*.json`) from `bronze/ehr_fhir/` into `hdp_dev.silver.fhir_resources`.
# MAGIC
# MAGIC **Flow:** Auto Loader (`binaryFile`, 25 files per batch) then parse the bundle, explode the entries, extract common fields (ids, UTC timestamp, status, primary code, value), run the DQ rules, quarantine, and MERGE on `resource_type` and `resource_id`. The raw resource stays in `resource_json`.
# MAGIC
# MAGIC **Invalid files:** a file that is not a valid `Bundle` is recorded in `hdp_dev.ops.dq_quarantine` with `record_type = 'FILE'` and is not loaded.
# MAGIC
# MAGIC **Timestamps:** FHIR dates carry local offsets and are stored as UTC.
# MAGIC
# MAGIC **Parameter:** `reset` = `true` drops the silver table, checkpoint, schema folder and this table's DQ rows (development only).
# MAGIC
# MAGIC **Run after:** `00_setup_ops` and `00b_setup_fhir`. It does not depend on the other silver tables.

# COMMAND ----------

import os, sys
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.append("/Workspace" + os.path.dirname(nb_path))
from dq_framework.fhir import run_fhir

dbutils.widgets.dropdown("reset", "false", ["false", "true"], "Reset (dev only)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run

# COMMAND ----------

run_id = run_fhir(spark, dbutils, reset=dbutils.widgets.get("reset") == "true")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify

# COMMAND ----------

from pyspark.sql import functions as F
s = spark.table("hdp_dev.silver.fhir_resources")
n, d = s.count(), s.select("resource_type", "resource_id").distinct().count()
print(f"silver rows: {n} | distinct keys: {d}")
assert n == d, "duplicate keys in silver"
print("bundle files loaded:", s.select("source_file").distinct().count())
display(s.groupBy("resource_type").count().orderBy(F.desc("count")))
display(spark.sql("""SELECT record_type, quarantine_reason, count(*) AS rows
                     FROM hdp_dev.ops.dq_quarantine WHERE table_name = 'fhir_resources' GROUP BY 1, 2"""))
display(spark.sql("""SELECT rule_name, severity, action, sum(failed) AS failed, sum(total) AS total
                     FROM hdp_dev.ops.dq_results WHERE table_name = 'fhir_resources'
                     GROUP BY 1, 2, 3 ORDER BY failed DESC"""))
