# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 10 Gold dimensions (SCD Type 2 and incremental)
# MAGIC **Purpose:** build and maintain the gold dimensions in `hdp_dev.gold` from silver, reading only changed rows through the Change Data Feed.
# MAGIC
# MAGIC **Run after:** `09_gold_setup` and all silver loads.
# MAGIC
# MAGIC | Table | Method |
# MAGIC |---|---|
# MAGIC | `dim_date` | Generated once (1900 to 2040), key `yyyyMMdd` |
# MAGIC | `dim_patient` | **Hybrid SCD.** New version when marital status or address fields change. Other attributes are overwritten (Type 1) |
# MAGIC | `dim_provider` | **Hybrid SCD.** New version when organization, specialty or address fields change. Other attributes are Type 1 |
# MAGIC | `dim_organization` | Type 1, merged on the key |
# MAGIC | `dim_payer` | Type 1, merged on the key, with an **Unknown / self-pay** member (key -1) |
# MAGIC
# MAGIC **How incremental works**
# MAGIC - `hdp_dev.ops.gold_watermarks` stores the last silver table version processed for each gold table.
# MAGIC - First run (or `full_refresh = true`, or a silver table was reloaded): read a full snapshot.
# MAGIC - Later runs: read only the changes after the stored version. If nothing changed, the step is skipped.
# MAGIC
# MAGIC **SCD Type 2 columns:** `valid_from`, `valid_to`, `is_current`. The first version starts at 1900-01-01 so older events still find a row. Later versions start when gold detects the change, because the source carries no effective date.
# MAGIC
# MAGIC **Keys:** SCD2 dimensions use `xxhash64(business key, valid_from)`, which is unique per version. Facts pick the version valid at the event date.
# MAGIC
# MAGIC **Parameter:** `full_refresh`. Use `true` only to rebuild type 1 dimensions. SCD2 history is kept and only compared, never wiped. Dropping an SCD2 table loses its history.

# COMMAND ----------

import os, sys
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.append("/Workspace" + os.path.dirname(nb_path))
from pyspark.sql import functions as F
from gold_common import *

dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"], "Full refresh")
FULL = dbutils.widgets.get("full_refresh") == "true"
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")
ensure_watermark_table(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_date (created once)

# COMMAND ----------

if not spark.catalog.tableExists(f"{GOLD}.dim_date"):
    dates = spark.sql("SELECT explode(sequence(to_date('1900-01-01'), to_date('2040-12-31'), interval 1 day)) AS date")
    dim_date = dates.select(
        date_key("date").alias("date_key"), "date",
        F.year("date").alias("year"), F.quarter("date").alias("quarter"),
        F.month("date").alias("month"), F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"), F.dayofweek("date").alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"), F.weekofyear("date").alias("week_of_year"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        F.date_format("date", "yyyy-MM").alias("year_month"))
    save_gold(spark, dim_date, "dim_date")
else:
    print("dim_date exists, skipped")

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_patient (hybrid SCD)
# MAGIC SSN, driver's licence, passport, prefix, suffix, maiden name and FIPS are not carried to gold.

# COMMAND ----------

P_SCD2 = ['marital', 'address', 'city', 'state', 'county', 'zip']
P_SCD1 = ['first', 'middle', 'last', 'full_name', 'birthdate', 'deathdate', 'is_deceased', 'gender', 'race', 'ethnicity', 'birthplace', 'lat', 'lon', 'income', 'healthcare_expenses', 'healthcare_coverage']
df, mode, tid, ver = read_changes(spark, "patients", ["patient_id"], "dim_patient", FULL)
print("dim_patient:", mode, "| silver version", ver)
if mode != "SKIP":
    src = df.select("patient_id", "first", "middle", "last",
                    F.concat_ws(" ", "first", "last").alias("full_name"),
                    "birthdate", "deathdate", F.col("deathdate").isNotNull().alias("is_deceased"),
                    "gender", "race", "ethnicity", "marital", "birthplace",
                    "address", "city", "state", "county", "zip", "lat", "lon",
                    "income", "healthcare_expenses", "healthcare_coverage",
                    F.current_timestamp().alias("_eff_ts"))
    stats = scd2_merge(spark, src, "dim_patient", "patient_id", "patient_key", P_SCD2, P_SCD1)
    set_watermark(spark, "dim_patient", "patients", tid, ver, mode, stats["rows"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_provider (hybrid SCD)

# COMMAND ----------

V_SCD2 = ['organization_id', 'organization_key', 'specialty', 'address', 'city', 'state', 'zip']
V_SCD1 = ['provider_name', 'gender', 'lat', 'lon', 'npi']
df, mode, tid, ver = read_changes(spark, "providers", ["provider_id"], "dim_provider", FULL)
print("dim_provider:", mode, "| silver version", ver)
if mode != "SKIP":
    src = df.select("provider_id", "provider_name", "gender", "specialty", "organization_id",
                    sk("organization_id").alias("organization_key"),
                    "address", "city", "state", "zip", "lat", "lon", "npi",
                    F.current_timestamp().alias("_eff_ts"))
    stats = scd2_merge(spark, src, "dim_provider", "provider_id", "provider_key", V_SCD2, V_SCD1,
                       unknown=dict(provider_id="UNKNOWN", provider_name="Unknown provider"))
    set_watermark(spark, "dim_provider", "providers", tid, ver, mode, stats["rows"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_organization (Type 1)

# COMMAND ----------

drop_if_legacy(spark, "dim_organization", "row_hash")
df, mode, tid, ver = read_changes(spark, "organizations", ["organization_id"], "dim_organization", FULL)
print("dim_organization:", mode, "| silver version", ver)
if mode != "SKIP":
    cols = ["organization_name", "address", "city", "state", "zip", "lat", "lon", "phone", "npi", "revenue", "utilization"]
    src = df.select(sk("organization_id").alias("organization_key"), "organization_id", *cols) \
            .withColumn("row_hash", row_hash(cols)).withColumn("gold_loaded_ts", F.current_timestamp())
    n = load_upsert(spark, src, "dim_organization", "organization_key", mode,
                    unknown=dict(organization_id="UNKNOWN", organization_name="Unknown organization"))
    set_watermark(spark, "dim_organization", "organizations", tid, ver, mode, n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_payer (Type 1)
# MAGIC The Unknown member covers encounters and claims with no payer (self-pay).

# COMMAND ----------

drop_if_legacy(spark, "dim_payer", "row_hash")
df, mode, tid, ver = read_changes(spark, "payers", ["payer_id"], "dim_payer", FULL)
print("dim_payer:", mode, "| silver version", ver)
if mode != "SKIP":
    base = df.select(sk("payer_id").alias("payer_key"), "payer_id", "payer_name", "ownership", "city",
                     F.col("state_headquartered").alias("state"), "zip", "phone",
                     "amount_covered", "amount_uncovered", "revenue", "covered_encounters",
                     "uncovered_encounters", "unique_customers", "member_months", "qols_avg")
    cols = [c for c in base.columns if c not in ("payer_key", "payer_id")]
    src = base.withColumn("row_hash", row_hash(cols)).withColumn("gold_loaded_ts", F.current_timestamp())
    n = load_upsert(spark, src, "dim_payer", "payer_key", mode,
                    unknown=dict(payer_id="UNKNOWN", payer_name="Unknown / self-pay", ownership="UNKNOWN"))
    set_watermark(spark, "dim_payer", "payers", tid, ver, mode, n)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify
# MAGIC Keys must be unique and non-null. Each business key must have exactly one current row, and no version may end before it starts.

# COMMAND ----------

checks = [check_key(spark, t, k) for t, k in [("dim_date", "date_key"), ("dim_patient", "patient_key"),
          ("dim_provider", "provider_key"), ("dim_organization", "organization_key"), ("dim_payer", "payer_key")]]
display(spark.createDataFrame(checks))

ok = all(c["ok"] for c in checks)
for name, bk, src_t, extra in [("dim_patient", "patient_id", "patients", 0), ("dim_provider", "provider_id", "providers", 1)]:
    t = spark.table(f"{GOLD}.{name}")
    cur = t.where("is_current")
    n_cur, n_ids = cur.count(), cur.select(bk).distinct().count()
    bad_range = t.where("valid_from >= valid_to").count()
    n_src = silver(spark, src_t).count() + extra
    print(f"{name}: versions {t.count()} | current {n_cur} | distinct current ids {n_ids} | silver+unknown {n_src} | bad ranges {bad_range}")
    ok = ok and n_cur == n_ids == n_src and bad_range == 0
for name, src_t in [("dim_organization", "organizations"), ("dim_payer", "payers")]:
    n_g, n_s = spark.table(f"{GOLD}.{name}").count(), silver(spark, src_t).count() + 1
    print(f"{name}: gold {n_g} | silver+unknown {n_s}")
    ok = ok and n_g == n_s
assert ok, "Dimension checks failed"
print("All dimension checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Optional: test SCD Type 2
# MAGIC 1. Pick a patient and note the city: `SELECT patient_id, city FROM hdp_dev.silver.patients ORDER BY patient_id LIMIT 1`
# MAGIC 2. Change it: `UPDATE hdp_dev.silver.patients SET city = 'TESTVILLE' WHERE patient_id = '<id>'`
# MAGIC 3. Re-run this notebook with `full_refresh = false`. `dim_patient` should log mode INCR and `new_version: 1`.
# MAGIC 4. Check: `SELECT patient_id, city, valid_from, valid_to, is_current FROM hdp_dev.gold.dim_patient WHERE patient_id = '<id>' ORDER BY valid_from` (two rows, the old one closed).
# MAGIC 5. Put the original city back with another `UPDATE` and re-run. A third version appears.
