from pyspark.sql import functions as F
from .config import T_CODE_FIXES
from .transforms import SCI_RE

def observation_numeric(df, spark):
    return df.withColumn("observation_value_numeric",
                         F.expr("try_cast(observation_value as double)"))

def repair_procedure_codes(df, spark):
    fixes = spark.table(T_CODE_FIXES).select(F.col("corrupted_code").alias("_fc"),
                                             F.col("repaired_code").alias("_rc"))
    norm = F.upper(F.trim(F.col("procedure_code")))
    df = df.withColumn("code_corrupted", F.coalesce(norm.rlike(SCI_RE), F.lit(False)))
    df = df.withColumn("_norm", norm).join(F.broadcast(fixes), F.col("_norm") == F.col("_fc"), "left")
    df = (df.withColumn("code_repaired", F.col("code_corrupted") & F.col("_rc").isNotNull())
            .withColumn("original_procedure_code", F.when(F.col("code_corrupted"), F.col("procedure_code")))
            .withColumn("procedure_code", F.when(F.col("code_repaired"), F.col("_rc")).otherwise(F.col("procedure_code")))
            .withColumn("code_system", F.when(F.col("code_repaired"), F.lit("HDP-SYNTHETIC")).otherwise(F.col("code_system")))
            .drop("_norm", "_fc", "_rc"))
    return df

HOOKS = {"observation_numeric": observation_numeric,
         "repair_procedure_codes": repair_procedure_codes}
