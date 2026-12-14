-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 DQ monitoring
-- MAGIC **Purpose:** read-only checks on the framework output. Run after any load. The queries also work as sources for a Databricks SQL or Power BI dashboard.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1. Latest run status per table

-- COMMAND ----------

SELECT table_name, status, rows_in, rows_good, rows_quarantined, error_message, event_ts
FROM (SELECT *, row_number() OVER (PARTITION BY table_name ORDER BY event_ts DESC) rn FROM hdp_dev.ops.dq_run_log)
WHERE rn = 1 ORDER BY table_name

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 2. Failing rules from each table's latest run

-- COMMAND ----------

SELECT r.table_name, r.rule_name, r.severity, r.action, sum(r.failed) AS failed, sum(r.total) AS total
FROM hdp_dev.ops.dq_results r JOIN (SELECT table_name, run_id FROM (SELECT table_name, run_id, row_number() OVER (PARTITION BY table_name ORDER BY max(run_ts) DESC) rn FROM hdp_dev.ops.dq_results GROUP BY table_name, run_id) WHERE rn = 1) l ON r.table_name = l.table_name AND r.run_id = l.run_id
GROUP BY r.table_name, r.rule_name, r.severity, r.action HAVING sum(r.failed) > 0
ORDER BY failed DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3. Quarantine by table and reason

-- COMMAND ----------

SELECT table_name, record_type, quarantine_reason, count(*) AS rows
FROM hdp_dev.ops.dq_quarantine GROUP BY table_name, record_type, quarantine_reason ORDER BY rows DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4. Reconciliation: silver + quarantined rows vs rows read
-- MAGIC The latest run's `rows_in` should equal good + quarantined.

-- COMMAND ----------

SELECT table_name, sum(rows_in) AS rows_in, sum(rows_good) AS rows_good, sum(rows_quarantined) AS rows_quarantined,
       sum(rows_in) - sum(rows_good) - sum(rows_quarantined) AS unexplained
FROM hdp_dev.ops.dq_run_log WHERE status = 'BATCH_DONE' GROUP BY table_name ORDER BY table_name

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 5. Sample quarantined rows

-- COMMAND ----------

SELECT table_name, failed_rules, record_key, source_file, row_json
FROM hdp_dev.ops.dq_quarantine WHERE record_type = 'ROW' ORDER BY quarantine_ts DESC LIMIT 50

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 6. Unmapped procedure codes

-- COMMAND ----------

SELECT get_json_object(row_json,'$.procedure_code') AS corrupted_code,
       get_json_object(row_json,'$.procedure_description') AS description, count(*) AS rows
FROM hdp_dev.ops.dq_quarantine
WHERE table_name='procedures' AND record_type='ROW'
  AND array_contains(failed_rules,'code_corrupted_unmapped')
GROUP BY 1, 2 ORDER BY rows DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 7. Sample of medications with stop before start:
-- MAGIC
-- MAGIC

-- COMMAND ----------

SELECT get_json_object(row_json,'$.start') AS start, get_json_object(row_json,'$.stop') AS stop,
       get_json_object(row_json,'$.medication_description') AS med
FROM hdp_dev.ops.dq_quarantine
WHERE table_name='medications' AND array_contains(failed_rules,'stop_after_start') LIMIT 20
