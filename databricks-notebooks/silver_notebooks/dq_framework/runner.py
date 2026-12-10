import uuid
from pyspark.sql import functions as F
from .config import *
from .transforms import clean_and_type
from .hooks import HOOKS
from .engine import load_rules, apply_rules, rule_counts, results_rows
from .writers import write_results, write_quarantine, log_run
from .silver_writer import merge_to_silver

def get_cfg(spark, table):
    r = spark.table(T_TABLE_CFG).where(f"table_name = '{table}' AND is_active").first()
    assert r, f"No active config for {table}"
    return r.asDict()

def make_batch_processor(cfg, run_id):
    table, keys = cfg["table_name"], cfg["merge_keys"]

    def process_batch(batch_df, batch_num):
        spark = batch_df.sparkSession
        if batch_df.isEmpty():
            print(f"[batch {batch_num}] empty, skipped"); return
        df = clean_and_type(batch_df, cfg)
        hook = HOOKS.get(cfg["pre_dq_hook"]) if cfg["pre_dq_hook"] else None
        if hook: df = hook(df, spark)
        df = df.cache()
        total = df.count()

        rules = load_rules(spark, table)
        flagged, is_bad, names, meta, orig_cols = apply_rules(spark, df, rules, keys)
        flagged = flagged.cache()
        counts = rule_counts(flagged, names)
        write_results(spark, results_rows(counts, names, meta), run_id, batch_num, table)

        good, bad = flagged.where(~is_bad), flagged.where(is_bad)
        bad_n = bad.count()
        if bad_n:
            write_quarantine(bad, orig_cols, run_id, batch_num, table, keys, "ROW")
        if "code_repaired" in df.columns:
            rep = flagged.where("code_repaired")
            if rep.limit(1).count():
                write_quarantine(rep, orig_cols, run_id, batch_num, table, keys, "AUDIT", reason="code_repaired")

        fail_rules = {n for n, (_, a) in meta.items() if a == "FAIL"}
        hit = [n for r in counts for i, n in enumerate(names) if n in fail_rules and int(r[f"r{i}"]) > 0]
        if hit:
            raise RuntimeError(f"FAIL-action rules triggered: {sorted(set(hit))}")

        merge_to_silver(spark, good, cfg)
        log_run(spark, run_id, table, "BATCH_DONE", total, total - bad_n, bad_n)
        print(f"[batch {batch_num}] rows: {total} | good: {total - bad_n} | quarantined: {bad_n}")
        flagged.unpersist(); df.unpersist()
    return process_batch

def run_table(spark, dbutils, table, reset=False):
    cfg = get_cfg(spark, table)
    p = paths(cfg["target_table"])
    target = f"{SILVER}.{cfg['target_table']}"
    if reset:
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        for x in (p["table_path"], p["ckpt"], p["schema_loc"]): dbutils.fs.rm(x, True)
        for t in (T_RESULTS, T_QUARANTINE, T_RUNLOG):
            spark.sql(f"DELETE FROM {t} WHERE table_name = '{table}'")
        print("Reset done")

    run_id = str(uuid.uuid4())
    log_run(spark, run_id, table, "STARTED")
    try:
        (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.schemaLocation", p["schema_loc"])
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("pathGlobFilter", cfg["file_glob"])
            .load(f"{lake('bronze')}/{cfg['source_folder']}/")
            .select("*", F.col("_metadata.file_path").alias("source_path"))
            .writeStream.foreachBatch(make_batch_processor(cfg, run_id))
            .option("checkpointLocation", p["ckpt"])
            .trigger(availableNow=True).start().awaitTermination())
        log_run(spark, run_id, table, "SUCCEEDED")
    except Exception as e:
        log_run(spark, run_id, table, "FAILED", err=str(e)[:2000])
        raise
    return run_id
