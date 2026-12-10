from pyspark.sql import functions as F
from .config import T_RESULTS, T_QUARANTINE, T_RUNLOG

def write_results(spark, rows, run_id, batch_num, table):
    df = spark.createDataFrame(rows, "ingest_date date, rule_name string, severity string, action string, "
                                     "failed long, total long, fail_pct double, status string")
    (df.withColumn("run_id", F.lit(run_id)).withColumn("batch_num", F.lit(int(batch_num)))
       .withColumn("table_name", F.lit(table)).withColumn("run_ts", F.current_timestamp())
       .select("run_id", "batch_num", "ingest_date", "table_name", "rule_name", "severity",
               "action", "failed", "total", "fail_pct", "status", "run_ts")
       .write.format("delta").mode("append").saveAsTable(T_RESULTS))

def write_quarantine(df, orig_cols, run_id, batch_num, table, merge_keys, record_type, reason=None):
    key = F.concat_ws("|", *[F.coalesce(F.col(k).cast("string"), F.lit("")) for k in merge_keys])
    reason_col = F.lit(reason) if reason else F.concat_ws(",", F.col("_failed_rules"))
    failed = F.col("_failed_rules") if not reason else F.array(F.lit(reason))
    (df.select(
        F.lit(run_id).alias("run_id"), F.lit(int(batch_num)).alias("batch_num"),
        F.lit(table).alias("table_name"), "ingest_date", F.lit(record_type).alias("record_type"),
        failed.alias("failed_rules"), reason_col.alias("quarantine_reason"),
        key.alias("record_key"), F.col("source_path").alias("source_file"),
        F.to_json(F.struct(*[F.col(c) for c in orig_cols])).alias("row_json"),
        F.current_timestamp().alias("quarantine_ts"))
       .write.format("delta").mode("append").saveAsTable(T_QUARANTINE))

def log_run(spark, run_id, table, status, rows_in=0, rows_good=0, rows_bad=0, err=None):
    spark.createDataFrame(
        [(run_id, table, status, int(rows_in), int(rows_good), int(rows_bad), err)],
        "run_id string, table_name string, status string, rows_in long, rows_good long, "
        "rows_quarantined long, error_message string"
    ).withColumn("event_ts", F.current_timestamp()).write.format("delta").mode("append").saveAsTable(T_RUNLOG)
