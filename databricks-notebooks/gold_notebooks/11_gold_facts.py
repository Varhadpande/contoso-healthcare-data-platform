# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 11 Gold facts (incremental)
# MAGIC **Purpose:** build the six gold fact tables from silver, loading only changed rows through the Change Data Feed.
# MAGIC
# MAGIC **Run after:** `10_gold_dimensions` (all dimension checks passed).
# MAGIC
# MAGIC | Fact | Grain | Source | Driving key |
# MAGIC |---|---|---|---|
# MAGIC | `fact_encounter` | one row per encounter | `encounters` | `encounter_id` |
# MAGIC | `fact_claim` | one row per claim | `claims` (+ its encounter) | `claim_id` |
# MAGIC | `fact_procedure` | one row per procedure | `procedures` | patient, encounter, code, start, stop |
# MAGIC | `fact_medication` | one row per medication | `medications` | patient, encounter, code, start, stop |
# MAGIC | `fact_condition` | one row per condition | `conditions` | patient, encounter, code, start |
# MAGIC | `fact_observation` | one row per observation | `observations` | patient, encounter, code, date, value |
# MAGIC
# MAGIC **Keys**
# MAGIC - Each fact has a hash key built from its business key. `MERGE` uses it, so a rerun updates rows instead of duplicating them.
# MAGIC - `patient_key` and `provider_key` are **point-in-time**: the dimension version valid at the event date (SCD2).
# MAGIC - Payer, organization and encounter keys use the stable hash keys. A missing payer (self-pay) becomes `-1`.
# MAGIC - Date keys are `yyyyMMdd` integers that join to `dim_date`.
# MAGIC
# MAGIC **Claims:** silver claims have no charge or paid amount, only outstanding balances. `fact_claim` links each claim to its encounter through `appointment_id` and carries the encounter's total cost and payer coverage as the financial figures.
# MAGIC
# MAGIC **Known limit:** each fact is driven by one silver table. A later change to the encounter does not update an existing claim, procedure or medication fact until you run with `full_refresh = true`.
# MAGIC
# MAGIC **Parameter:** `full_refresh`. `true` overwrites every fact from a full snapshot.

# COMMAND ----------

import os, sys
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.append("/Workspace" + os.path.dirname(nb_path))
from pyspark.sql import functions as F
from gold_common import *

dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"], "Full refresh")
FULL = dbutils.widgets.get("full_refresh") == "true"
spark.conf.set("spark.sql.session.timeZone", "UTC")
ensure_watermark_table(spark)

for d in ["dim_patient", "dim_provider", "dim_payer", "dim_organization"]:
    assert spark.catalog.tableExists(f"{GOLD}.{d}"), f"{d} is missing. Run 10_gold_dimensions first."
dim_patient  = spark.table(f"{GOLD}.dim_patient")
dim_provider = spark.table(f"{GOLD}.dim_provider")

# COMMAND ----------

def lk(df, dim, bk, dim_bk, dim_key, out):
    """Look up a type 1 dimension key. A missing id or a missing member becomes -1 (Unknown)."""
    d = spark.table(f"{GOLD}.{dim}").select(F.col(dim_bk).alias("_lk"), F.col(dim_key).alias(out))
    j = df.join(F.broadcast(d), F.col(bk) == F.col("_lk"), "left").drop("_lk")
    return j.withColumn(out, F.coalesce(F.col(out), F.lit(-1).cast("long")))

def with_encounter(df):
    """Adds the encounter's provider, payer and organization ids (used by procedures, medications, etc.)."""
    e = silver(spark, "encounters").select(
        F.col("encounter_id").alias("_e_id"), F.col("provider_id").alias("_e_provider_id"),
        F.col("payer_id").alias("_e_payer_id"), F.col("organization_id").alias("_e_org_id"))
    return df.join(e, df["encounter_id"] == F.col("_e_id"), "left").drop("_e_id")

def enc_key(c="encounter_id"):
    return F.when(F.col(c).isNull(), F.lit(-1).cast("long")).otherwise(sk(c))

def run_fact(name, source, keys, key_col, builder):
    df, mode, tid, ver = read_changes(spark, source, keys, name, FULL)
    print(f"{name}: {mode} | silver {source} version {ver}")
    if mode == "SKIP":
        return
    n = load_upsert(spark, builder(df), name, key_col, mode)
    set_watermark(spark, name, source, tid, ver, mode, n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### fact_encounter

# COMMAND ----------

def build_encounter(df):
    d = df.withColumn("_ev", F.coalesce("start", F.current_timestamp()))
    d = asof_key(d, dim_patient, "patient_id", "_ev", "patient_key", "patient_key")
    d = asof_key(d, dim_provider, "provider_id", "_ev", "provider_key", "provider_key")
    d = lk(d, "dim_organization", "organization_id", "organization_id", "organization_key", "organization_key")
    d = lk(d, "dim_payer", "payer_id", "payer_id", "payer_key", "payer_key")
    return d.select(
        sk("encounter_id").alias("encounter_key"), "encounter_id",
        "patient_key", "provider_key", "organization_key", "payer_key",
        F.col("start").alias("start_ts"), F.col("stop").alias("stop_ts"),
        date_key("start").alias("start_date_key"), date_key("stop").alias("end_date_key"),
        F.col("encounterclass").alias("encounter_class"), "encounter_code", "encounter_description",
        "reason_code", "reason_description",
        "base_encounter_cost", "total_claim_cost", "payer_coverage",
        (F.col("total_claim_cost") - F.col("payer_coverage")).alias("patient_cost"),
        ((F.unix_timestamp("stop") - F.unix_timestamp("start")) / 60).cast("long").alias("duration_minutes"),
        F.current_timestamp().alias("gold_loaded_ts"))

run_fact("fact_encounter", "encounters", ["encounter_id"], "encounter_key", build_encounter)

# COMMAND ----------

# MAGIC %md
# MAGIC ### fact_claim
# MAGIC Joined to the claim's encounter through `appointment_id`. `encounter_key` is -1 when the claim has no matching encounter.

# COMMAND ----------

def build_claim(df):
    enc = silver(spark, "encounters").select(
        F.col("encounter_id").alias("_enc_id"), F.col("total_claim_cost").alias("encounter_total_cost"),
        F.col("payer_coverage").alias("encounter_payer_coverage"))
    d = df.join(enc, df["appointment_id"] == F.col("_enc_id"), "left")
    d = d.withColumn("_ev", F.coalesce("servicedate", F.current_timestamp()))
    d = asof_key(d, dim_patient, "patient_id", "_ev", "patient_key", "patient_key")
    d = asof_key(d, dim_provider, "provider_id", "_ev", "provider_key", "provider_key")
    d = lk(d, "dim_payer", "primary_insurance_id", "payer_id", "payer_key", "primary_payer_key")
    d = lk(d, "dim_payer", "secondary_insurance_id", "payer_id", "payer_key", "secondary_payer_key")
    diag = [f"diagnosis{i}" for i in range(1, 9)]
    ndiag = sum((F.col(c).isNotNull().cast("int") for c in diag), F.lit(0))
    outstanding = (F.coalesce("outstanding1", F.lit(0)) + F.coalesce("outstanding2", F.lit(0))
                   + F.coalesce("outstandingp", F.lit(0)))
    return d.select(
        sk("claim_id").alias("claim_key"), "claim_id",
        "patient_key", "provider_key", "primary_payer_key", "secondary_payer_key",
        F.when(F.col("_enc_id").isNull(), F.lit(-1).cast("long")).otherwise(sk("appointment_id")).alias("encounter_key"),
        F.col("_enc_id").isNotNull().alias("encounter_linked"),
        F.col("servicedate").alias("service_ts"), date_key("servicedate").alias("service_date_key"),
        date_key("lastbilleddate1").alias("last_billed_date_key"),
        "status1", "status2", "statusp",
        F.col("healthcareclaimtypeid1").alias("claim_type_id1"), F.col("healthcareclaimtypeid2").alias("claim_type_id2"),
        "outstanding1", "outstanding2", "outstandingp", outstanding.alias("total_outstanding"),
        F.col("diagnosis1").alias("primary_diagnosis"), ndiag.alias("diagnosis_count"),
        "referring_provider_id", "department_id",
        "encounter_total_cost", "encounter_payer_coverage",
        (F.col("encounter_total_cost") - F.col("encounter_payer_coverage")).alias("encounter_patient_cost"),
        F.current_timestamp().alias("gold_loaded_ts"))

run_fact("fact_claim", "claims", ["claim_id"], "claim_key", build_claim)

# COMMAND ----------

# MAGIC %md
# MAGIC ### fact_procedure
# MAGIC Provider and payer come from the procedure's encounter. `code_repaired` and `original_procedure_code` keep the code-repair history.

# COMMAND ----------

def build_procedure(df):
    d = with_encounter(df).withColumn("_ev", F.coalesce("start", F.current_timestamp()))
    d = asof_key(d, dim_patient, "patient_id", "_ev", "patient_key", "patient_key")
    d = asof_key(d, dim_provider, "_e_provider_id", "_ev", "provider_key", "provider_key", dim_bk="provider_id")
    d = lk(d, "dim_organization", "_e_org_id", "organization_id", "organization_key", "organization_key")
    d = lk(d, "dim_payer", "_e_payer_id", "payer_id", "payer_key", "payer_key")
    return d.select(
        sk("patient_id", "encounter_id", "procedure_code", "start", "stop").alias("procedure_key"),
        "patient_key", enc_key().alias("encounter_key"), "provider_key", "organization_key", "payer_key",
        F.col("start").alias("start_ts"), F.col("stop").alias("stop_ts"),
        date_key("start").alias("start_date_key"),
        "code_system", "procedure_code", "procedure_description", "reason_code", "reason_description",
        "base_cost", F.coalesce("code_repaired", F.lit(False)).alias("code_repaired"), "original_procedure_code",
        F.current_timestamp().alias("gold_loaded_ts"))

run_fact("fact_procedure", "procedures", ["patient_id", "encounter_id", "procedure_code", "start", "stop"],
         "procedure_key", build_procedure)

# COMMAND ----------

# MAGIC %md
# MAGIC ### fact_medication

# COMMAND ----------

def build_medication(df):
    d = with_encounter(df).withColumn("_ev", F.coalesce("start", F.current_timestamp()))
    d = asof_key(d, dim_patient, "patient_id", "_ev", "patient_key", "patient_key")
    d = asof_key(d, dim_provider, "_e_provider_id", "_ev", "provider_key", "provider_key", dim_bk="provider_id")
    d = lk(d, "dim_organization", "_e_org_id", "organization_id", "organization_key", "organization_key")
    d = lk(d, "dim_payer", "payer_id", "payer_id", "payer_key", "payer_key")
    return d.select(
        sk("patient_id", "encounter_id", "medication_code", "start", "stop").alias("medication_key"),
        "patient_key", enc_key().alias("encounter_key"), "provider_key", "organization_key", "payer_key",
        F.col("start").alias("start_ts"), F.col("stop").alias("stop_ts"),
        date_key("start").alias("start_date_key"), date_key("stop").alias("end_date_key"),
        "medication_code", "medication_description",
        F.col("reasoncode").alias("reason_code"), F.col("reasondescription").alias("reason_description"),
        "base_cost", "payer_coverage", "total_cost",
        (F.col("total_cost") - F.col("payer_coverage")).alias("patient_cost"), "dispenses",
        F.current_timestamp().alias("gold_loaded_ts"))

run_fact("fact_medication", "medications", ["patient_id", "encounter_id", "medication_code", "start", "stop"],
         "medication_key", build_medication)

# COMMAND ----------

# MAGIC %md
# MAGIC ### fact_condition
# MAGIC `is_active` is true when the condition has no stop date.

# COMMAND ----------

def build_condition(df):
    d = with_encounter(df).withColumn("_ev", F.coalesce(F.col("start").cast("timestamp"), F.current_timestamp()))
    d = asof_key(d, dim_patient, "patient_id", "_ev", "patient_key", "patient_key")
    d = asof_key(d, dim_provider, "_e_provider_id", "_ev", "provider_key", "provider_key", dim_bk="provider_id")
    d = lk(d, "dim_organization", "_e_org_id", "organization_id", "organization_key", "organization_key")
    return d.select(
        sk("patient_id", "encounter_id", "condition_code", "start").alias("condition_key"),
        "patient_key", enc_key().alias("encounter_key"), "provider_key", "organization_key",
        F.col("start").alias("start_date"), F.col("stop").alias("stop_date"),
        date_key("start").alias("start_date_key"), date_key("stop").alias("end_date_key"),
        F.col("stop").isNull().alias("is_active"),
        F.datediff(F.coalesce("stop", F.current_date()), "start").alias("duration_days"),
        "code_system", "condition_code", "condition_description",
        F.current_timestamp().alias("gold_loaded_ts"))

run_fact("fact_condition", "conditions", ["patient_id", "encounter_id", "condition_code", "start"],
         "condition_key", build_condition)

# COMMAND ----------

# MAGIC %md
# MAGIC ### fact_observation
# MAGIC The largest fact (about 800,000 rows). `encounter_key` is -1 for observations with no encounter.

# COMMAND ----------

def build_observation(df):
    d = with_encounter(df).withColumn("_ev", F.coalesce("observation_date", F.current_timestamp()))
    d = asof_key(d, dim_patient, "patient_id", "_ev", "patient_key", "patient_key")
    d = asof_key(d, dim_provider, "_e_provider_id", "_ev", "provider_key", "provider_key", dim_bk="provider_id")
    return d.select(
        sk("patient_id", "encounter_id", "observation_code", "observation_date", "observation_value").alias("observation_key"),
        "patient_key", enc_key().alias("encounter_key"), "provider_key",
        F.col("observation_date").alias("observation_ts"), date_key("observation_date").alias("observation_date_key"),
        "category", "observation_code", "observation_description", "observation_value",
        "observation_value_numeric", "units", "value_type",
        F.current_timestamp().alias("gold_loaded_ts"))

run_fact("fact_observation", "observations", ["patient_id", "encounter_id", "observation_code", "observation_date", "observation_value"],
         "observation_key", build_observation)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify
# MAGIC Row counts should equal silver, keys must be unique, and every non-Unknown encounter key must exist in `fact_encounter`.

# COMMAND ----------

facts = [("fact_encounter", "encounters", "encounter_key"), ("fact_claim", "claims", "claim_key"),
         ("fact_procedure", "procedures", "procedure_key"), ("fact_medication", "medications", "medication_key"),
         ("fact_condition", "conditions", "condition_key"), ("fact_observation", "observations", "observation_key")]
rows, ok = [], True
for name, src, key in facts:
    t = spark.table(f"{GOLD}.{name}")
    n, d = t.count(), t.select(key).distinct().count()
    s = silver(spark, src).count()
    unk_patient = t.where("patient_key = -1").count()
    unk_provider = t.where("provider_key = -1").count() if "provider_key" in t.columns else None
    rows.append((name, n, s, d, unk_patient, unk_provider))
    ok = ok and n == s and n == d
display(spark.createDataFrame(rows, "fact string, gold_rows long, silver_rows long, distinct_keys long, unknown_patient long, unknown_provider long"))

enc = spark.table(f"{GOLD}.fact_encounter").select("encounter_key")
for name in ["fact_claim", "fact_procedure", "fact_medication", "fact_condition", "fact_observation"]:
    t = spark.table(f"{GOLD}.{name}")
    orphans = t.where("encounter_key <> -1").join(enc, "encounter_key", "left_anti").count()
    no_enc = t.where("encounter_key = -1").count()
    print(f"{name}: orphan encounter keys {orphans} | no encounter (-1): {no_enc}")
    ok = ok and orphans == 0

c = spark.table(f"{GOLD}.fact_claim")
print("claims linked to an encounter:", c.where("encounter_linked").count(), "of", c.count())
assert ok, "Fact checks failed"
print("All fact checks passed")
