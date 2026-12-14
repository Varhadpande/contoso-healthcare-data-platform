-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00b Setup: FHIR config and rules
-- MAGIC **Purpose:** register the FHIR table (`fhir_resources`) in the framework. Run once, after `00_setup_ops`.
-- MAGIC
-- MAGIC **Source:** `bronze/ehr_fhir/<date>/*.json` (FHIR bundles). One silver row per bundle entry, keyed by `resource_type` and `resource_id`.
-- MAGIC
-- MAGIC **Rules**
-- MAGIC - Quarantined: `resource_type`, `resource_id` or `resource_json` is null.
-- MAGIC - Warn only: patient id missing on clinical resources, timestamp fails to parse, patient id differs from the bundle file name.
-- MAGIC - Invalid bundle files (not a `Bundle`, or no `entry`) are stored in `dq_quarantine` with `record_type = 'FILE'`.
-- MAGIC
-- MAGIC Re-running is safe: only the `fhir_resources` rows are replaced.

-- COMMAND ----------

DELETE FROM hdp_dev.ops.silver_table_config WHERE table_name = 'fhir_resources'

-- COMMAND ----------

INSERT INTO hdp_dev.ops.silver_table_config VALUES
('fhir_resources','ehr_fhir','*.json','fhir_resources',array('resource_type','resource_id'),cast(map() as map<string,string>),cast(array() as array<string>),cast(array() as array<string>),cast(array() as array<string>),cast(array() as array<string>),cast(array() as array<string>),cast(array() as array<string>),'',cast(null as string),true)

-- COMMAND ----------

DELETE FROM hdp_dev.ops.dq_rule_config WHERE table_name = 'fhir_resources'

-- COMMAND ----------

INSERT INTO hdp_dev.ops.dq_rule_config VALUES
(1000+1,'fhir_resources','resource_type_not_null','EXPRESSION','POST_LOAD',cast(null as string),'resource_type IS NULL',cast(null as string),cast(null as string),'HIGH','QUARANTINE',true),
(1000+2,'fhir_resources','resource_id_not_null','EXPRESSION','POST_LOAD',cast(null as string),'resource_id IS NULL',cast(null as string),cast(null as string),'HIGH','QUARANTINE',true),
(1000+3,'fhir_resources','resource_json_not_null','EXPRESSION','POST_LOAD',cast(null as string),'resource_json IS NULL',cast(null as string),cast(null as string),'HIGH','QUARANTINE',true),
(1000+4,'fhir_resources','patient_id_present','EXPRESSION','POST_LOAD',cast(null as string),'patient_id IS NULL AND resource_type NOT IN (\'Practitioner\',\'Organization\',\'Location\',\'Medication\',\'Coverage\',\'PractitionerRole\',\'Provenance\')',cast(null as string),cast(null as string),'LOW','WARN',true),
(1000+5,'fhir_resources','effective_ts_parses','EXPRESSION','POST_LOAD',cast(null as string),'effective_raw IS NOT NULL AND effective_ts IS NULL',cast(null as string),cast(null as string),'LOW','WARN',true),
(1000+6,'fhir_resources','patient_matches_file_name','EXPRESSION','POST_LOAD',cast(null as string),'patient_id IS NOT NULL AND bundle_patient_id IS NOT NULL AND patient_id <> bundle_patient_id',cast(null as string),cast(null as string),'LOW','WARN',true)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Verify
-- MAGIC Expected: 1 config row and 6 rules.

-- COMMAND ----------

SELECT table_name, source_folder, file_glob, merge_keys FROM hdp_dev.ops.silver_table_config WHERE table_name = 'fhir_resources'

-- COMMAND ----------

SELECT rule_name, severity, action, fail_expr FROM hdp_dev.ops.dq_rule_config WHERE table_name = 'fhir_resources' ORDER BY rule_id

-- COMMAND ----------

SELECT table_name, column_name, data_type
FROM hdp_dev.information_schema.columns
WHERE table_schema = 'silver'
ORDER BY table_name, ordinal_position
