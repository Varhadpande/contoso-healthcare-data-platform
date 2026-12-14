-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 09 Gold setup
-- MAGIC **Purpose:** one-time preparation for incremental gold loads.
-- MAGIC
-- MAGIC 1. Create the `hdp_dev.gold` schema.
-- MAGIC 2. Create `hdp_dev.ops.gold_watermarks`, which stores the last silver table version each gold table has processed.
-- MAGIC 3. Turn on **Change Data Feed** for all 11 silver tables, so gold can read only the rows that changed.
-- MAGIC
-- MAGIC **Run:** once, after the silver tables are loaded and **before** the first run of `10_gold_dimensions`. Change Data Feed records changes only from the moment it is turned on, so the first gold run reads a full snapshot and later runs read changes.
-- MAGIC
-- MAGIC **Safe to re-run.** If you drop and reload a silver table, run the gold notebooks with `full_refresh = true` once.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS hdp_dev.gold

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS hdp_dev.ops.gold_watermarks (
  gold_table STRING, source_table STRING, source_table_id STRING, last_version BIGINT,
  last_mode STRING, rows_processed BIGINT, updated_ts TIMESTAMP)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.claims SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.conditions SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.encounters SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.medications SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.observations SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.organizations SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.patients SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.payers SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.procedures SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.providers SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

ALTER TABLE hdp_dev.silver.fhir_resources SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Verify
-- MAGIC Each statement should return `true`. Check a few tables (the `ALTER` cells above fail loudly if a table is missing).

-- COMMAND ----------

SHOW TBLPROPERTIES hdp_dev.silver.patients ('delta.enableChangeDataFeed')

-- COMMAND ----------

SHOW TBLPROPERTIES hdp_dev.silver.claims ('delta.enableChangeDataFeed')

-- COMMAND ----------

SELECT * FROM hdp_dev.ops.gold_watermarks
