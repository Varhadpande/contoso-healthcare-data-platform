# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 12 Gold marts
# MAGIC **Purpose:** build the pre-aggregated tables that Power BI and dashboards read. Each mart is rebuilt in full from the gold facts and dimensions on every run. They are small, so a full rebuild is fast and always consistent with the facts.
# MAGIC
# MAGIC **Run after:** `11_gold_facts` has passed its checks.
# MAGIC
# MAGIC | Mart | Grain | Use |
# MAGIC |---|---|---|
# MAGIC | `mart_patient_360` | one row per current patient | Demographics plus encounter, claim, procedure, medication, condition and observation totals |
# MAGIC | `mart_payer_performance` | payer by month | Encounter cost, payer coverage, patient cost, coverage rate, claim count and outstanding balance |
# MAGIC | `mart_top_conditions` | one row per condition code | Occurrences, distinct patients, active cases, average duration, rank |
# MAGIC | `mart_provider_productivity` | provider by year | Encounters, distinct patients, cost and procedures |
# MAGIC | `mart_monthly_encounters` | month by encounter class | Volume and cost trend |
# MAGIC
# MAGIC **Notes**
# MAGIC - Facts hold point-in-time patient and provider keys (one per SCD2 version), so marts map them back to the business id before grouping.
# MAGIC - Claims have no separate charge or paid amount. Payer money comes from encounters, and claims add the outstanding balance.
# MAGIC - Marts are overwritten each run, so no watermark is needed.

# COMMAND ----------

import os, sys
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.append("/Workspace" + os.path.dirname(nb_path))
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from gold_common import *

spark.conf.set("spark.sql.session.timeZone", "UTC")
g = lambda n: spark.table(f"{GOLD}.{n}")
for t in ["dim_patient", "dim_provider", "dim_payer", "dim_date", "fact_encounter", "fact_claim",
          "fact_procedure", "fact_medication", "fact_condition", "fact_observation"]:
    assert spark.catalog.tableExists(f"{GOLD}.{t}"), f"{t} is missing. Run 10 and 11 first."

# patient_key and provider_key are per version. These maps return the business id for any version.
dp  = g("dim_patient").select("patient_key", "patient_id")
dpr = g("dim_provider").select("provider_key", "provider_id", "provider_name", "specialty")
dd  = g("dim_date").select("date_key", "year", "month", "year_month")

def with_patient(df):
    return df.join(dp, "patient_key", "left")

# COMMAND ----------

# MAGIC %md
# MAGIC ### mart_monthly_encounters

# COMMAND ----------

fe = with_patient(g("fact_encounter"))
monthly = (fe.join(dd, fe["start_date_key"] == dd["date_key"], "left")
    .groupBy("year", "month", "year_month", "encounter_class")
    .agg(F.count("*").alias("encounters"),
         F.countDistinct("patient_id").alias("distinct_patients"),
         F.sum("total_claim_cost").alias("total_cost"),
         F.sum("payer_coverage").alias("payer_coverage"),
         F.sum("patient_cost").alias("patient_cost"),
         F.avg("duration_minutes").alias("avg_duration_minutes"))
    .withColumn("avg_cost_per_encounter", F.col("total_cost") / F.col("encounters"))
    .withColumn("gold_loaded_ts", F.current_timestamp()))
save_gold(spark, monthly, "mart_monthly_encounters")

# COMMAND ----------

# MAGIC %md
# MAGIC ### mart_payer_performance
# MAGIC Encounter money by payer and month, plus claim count and outstanding balance by primary payer and service month.

# COMMAND ----------

fe_p = g("fact_encounter")
enc = (fe_p.join(dd, F.col("start_date_key") == F.col("date_key"), "left")
    .groupBy("payer_key", "year", "month", "year_month")
    .agg(F.count("*").alias("encounters"), F.sum("total_claim_cost").alias("total_cost"),
         F.sum("payer_coverage").alias("payer_coverage"), F.sum("patient_cost").alias("patient_cost")))

fc = g("fact_claim")
clm = (fc.join(dd, F.col("service_date_key") == F.col("date_key"), "left")
    .groupBy(F.col("primary_payer_key").alias("payer_key"), "year", "month", "year_month")
    .agg(F.count("*").alias("claims"), F.sum("total_outstanding").alias("total_outstanding")))

dpay = g("dim_payer").select("payer_key", "payer_id", "payer_name", "ownership")
payer_perf = (enc.join(clm, ["payer_key", "year", "month", "year_month"], "full_outer")
    .join(dpay, "payer_key", "left")
    .withColumn("coverage_rate", F.when(F.col("total_cost") > 0, F.col("payer_coverage") / F.col("total_cost")))
    .withColumn("patient_cost_rate", F.when(F.col("total_cost") > 0, F.col("patient_cost") / F.col("total_cost")))
    .na.fill({"encounters": 0, "claims": 0})
    .withColumn("gold_loaded_ts", F.current_timestamp())
    .select("payer_key", "payer_id", "payer_name", "ownership", "year", "month", "year_month",
            "encounters", "total_cost", "payer_coverage", "patient_cost", "coverage_rate", "patient_cost_rate",
            "claims", "total_outstanding", "gold_loaded_ts"))
save_gold(spark, payer_perf, "mart_payer_performance")

# COMMAND ----------

# MAGIC %md
# MAGIC ### mart_top_conditions

# COMMAND ----------

fcnd = with_patient(g("fact_condition"))
top = (fcnd.groupBy("code_system", "condition_code", "condition_description")
    .agg(F.count("*").alias("occurrences"),
         F.countDistinct("patient_id").alias("distinct_patients"),
         F.sum(F.col("is_active").cast("int")).alias("active_cases"),
         F.avg("duration_days").alias("avg_duration_days"))
    .withColumn("rank_by_occurrences", F.row_number().over(Window.orderBy(F.desc("occurrences"), "condition_code")))
    .withColumn("gold_loaded_ts", F.current_timestamp()))
save_gold(spark, top, "mart_top_conditions")

# COMMAND ----------

# MAGIC %md
# MAGIC ### mart_provider_productivity
# MAGIC Provider keys are per version, so the facts are mapped to the provider's business id first.

# COMMAND ----------

dpr_k = dpr.select("provider_key", "provider_id")
cur_prov = (g("dim_provider").where("is_current")
            .select("provider_id", "provider_name", "specialty"))

fe2 = (with_patient(g("fact_encounter"))
       .join(dpr_k, "provider_key", "left")
       .join(dd, F.col("start_date_key") == F.col("date_key"), "left"))
prov_enc = (fe2.groupBy("provider_id", "year")
    .agg(F.count("*").alias("encounters"), F.countDistinct("patient_id").alias("distinct_patients"),
         F.sum("total_claim_cost").alias("total_cost"), F.sum("payer_coverage").alias("payer_coverage")))

fp = (g("fact_procedure")
      .join(dpr_k, "provider_key", "left")
      .join(dd, F.col("start_date_key") == F.col("date_key"), "left"))
prov_proc = fp.groupBy("provider_id", "year").agg(F.count("*").alias("procedures"))

productivity = (prov_enc.join(prov_proc, ["provider_id", "year"], "full_outer")
    .join(cur_prov, "provider_id", "left")
    .na.fill({"encounters": 0, "distinct_patients": 0, "procedures": 0})
    .withColumn("avg_cost_per_encounter",
                F.when(F.col("encounters") > 0, F.col("total_cost") / F.col("encounters")))
    .withColumn("gold_loaded_ts", F.current_timestamp())
    .select("provider_id", "provider_name", "specialty", "year", "encounters", "distinct_patients",
            "total_cost", "payer_coverage", "avg_cost_per_encounter", "procedures", "gold_loaded_ts"))
save_gold(spark, productivity, "mart_provider_productivity")

# COMMAND ----------

# MAGIC %md
# MAGIC ### mart_patient_360
# MAGIC One row per current patient. Patients with no activity get zero counts.

# COMMAND ----------

def per_patient(df, **aggs):
    return with_patient(df).groupBy("patient_id").agg(*[v.alias(k) for k, v in aggs.items()])

enc360 = per_patient(g("fact_encounter"),
    encounters=F.count("*"), total_cost=F.sum("total_claim_cost"), payer_coverage=F.sum("payer_coverage"),
    patient_cost=F.sum("patient_cost"), first_encounter_ts=F.min("start_ts"), last_encounter_ts=F.max("start_ts"),
    last_encounter_class=F.max_by("encounter_class", "start_ts"))
clm360  = per_patient(g("fact_claim"), claims=F.count("*"), total_outstanding=F.sum("total_outstanding"))
proc360 = per_patient(g("fact_procedure"), procedures=F.count("*"))
med360  = per_patient(g("fact_medication"), medications=F.count("*"), medication_cost=F.sum("total_cost"))
cond360 = per_patient(g("fact_condition"), conditions=F.count("*"), active_conditions=F.sum(F.col("is_active").cast("int")))
obs360  = per_patient(g("fact_observation"), observations=F.count("*"))

cur = g("dim_patient").where("is_current").select(
    "patient_id", "full_name", "birthdate", "deathdate", "is_deceased", "gender", "race", "ethnicity",
    "marital", "city", "state", "county", "zip", "income", "healthcare_expenses", "healthcare_coverage")
p360 = cur
for part in [enc360, clm360, proc360, med360, cond360, obs360]:
    p360 = p360.join(part, "patient_id", "left")
count_cols = ["encounters", "claims", "procedures", "medications", "conditions", "active_conditions", "observations"]
p360 = (p360.na.fill(0, count_cols)
        .withColumn("age_years", F.floor(F.months_between(F.coalesce("deathdate", F.current_date()), "birthdate") / 12).cast("int"))
        .withColumn("gold_loaded_ts", F.current_timestamp()))
save_gold(spark, p360, "mart_patient_360")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify
# MAGIC Each mart must reconcile to the facts it was built from.

# COMMAND ----------

def total(df, c):
    return df.agg(F.coalesce(F.sum(c), F.lit(0))).first()[0]

fe_all = g("fact_encounter")
results = []
def chk(name, left, right):
    ok = abs(float(left) - float(right)) < 0.01
    results.append((name, float(left), float(right), ok))

chk("monthly encounters = fact_encounter rows", total(g("mart_monthly_encounters"), "encounters"), fe_all.count())
chk("monthly total_cost = fact_encounter cost", total(g("mart_monthly_encounters"), "total_cost"), total(fe_all, "total_claim_cost"))
chk("payer perf encounters = fact_encounter rows", total(g("mart_payer_performance"), "encounters"), fe_all.count())
chk("payer perf total_cost = fact_encounter cost", total(g("mart_payer_performance"), "total_cost"), total(fe_all, "total_claim_cost"))
chk("payer perf claims = fact_claim rows", total(g("mart_payer_performance"), "claims"), g("fact_claim").count())
chk("top conditions occurrences = fact_condition rows", total(g("mart_top_conditions"), "occurrences"), g("fact_condition").count())
chk("provider encounters = fact_encounter rows", total(g("mart_provider_productivity"), "encounters"), fe_all.count())
chk("provider procedures = fact_procedure rows", total(g("mart_provider_productivity"), "procedures"), g("fact_procedure").count())
chk("patient_360 rows = current patients", g("mart_patient_360").count(), g("dim_patient").where("is_current").count())
chk("patient_360 encounters = fact_encounter rows", total(g("mart_patient_360"), "encounters"), fe_all.where("patient_key <> -1").count())
chk("patient_360 observations = fact_observation rows", total(g("mart_patient_360"), "observations"), g("fact_observation").where("patient_key <> -1").count())

display(spark.createDataFrame(results, "check string, mart_value double, fact_value double, passed boolean"))
assert all(r[3] for r in results), "Mart reconciliation failed"
print("All mart checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Preview

# COMMAND ----------

display(g("mart_payer_performance").orderBy(F.desc("total_cost")).limit(10))
display(g("mart_top_conditions").orderBy("rank_by_occurrences").limit(10))
display(g("mart_patient_360").orderBy(F.desc("total_cost")).limit(10))
