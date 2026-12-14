import uuid
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from .config import *
from .engine import load_rules, apply_rules, rule_counts, results_rows
from .writers import write_results, write_quarantine, log_run
from .runner import get_cfg

TABLE_NAME = "fhir_resources"
BUNDLE_SCHEMA = ("struct<resourceType:string,type:string,id:string,"
                 "entry:array<struct<fullUrl:string,resource:string,request:struct<method:string,url:string>>>>")
BAD_FILE_COND = "bundle_type is null or bundle_type <> 'Bundle' or entry is null"
UUID_RE = r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"


def parse_bundles(files):
    txt = files.withColumn("txt", F.col("content").cast("string"))
    return (txt.withColumn("b", F.from_json("txt", BUNDLE_SCHEMA))
               .select("path", "modificationTime",
                       F.col("b.resourceType").alias("bundle_type"),
                       F.col("b.entry").alias("entry"),
                       F.length("txt").alias("file_chars")))


def explode_entries(b):
    e = (b.where(~F.expr(BAD_FILE_COND))
          .select("path", "modificationTime", F.posexplode("entry").alias("entry_index", "e")))
    return e.select("path", "modificationTime", "entry_index",
                    F.col("e.fullUrl").alias("full_url"),
                    F.col("e.resource").alias("resource_json"),
                    F.col("e.request.method").alias("request_method"),
                    F.col("e.request.url").alias("request_url"))


def jget(p):
    return F.get_json_object("resource_json", p)


def ref_id(c):
    return F.regexp_replace(c, r"^(urn:uuid:|Patient/|Encounter/)", "")


def _first(*paths):
    return F.coalesce(*[jget(p) for p in paths])


def extract_resources(e):
    df = (e.withColumn("resource_type", jget("$.resourceType"))
           .withColumn("resource_id", jget("$.id"))
           .withColumn("patient_ref", _first("$.subject.reference", "$.patient.reference", "$.beneficiary.reference"))
           .withColumn("encounter_ref", _first("$.encounter.reference", "$.context.encounter[0].reference", "$.item[0].encounter[0].reference"))
           .withColumn("patient_id", F.when(F.col("resource_type") == "Patient", F.col("resource_id"))
                                      .otherwise(ref_id(F.col("patient_ref"))))
           .withColumn("encounter_id", F.when(F.col("resource_type") == "Encounter", F.col("resource_id"))
                                        .otherwise(ref_id(F.col("encounter_ref"))))
           .withColumn("effective_raw", _first("$.effectiveDateTime", "$.onsetDateTime", "$.occurrenceDateTime",
                       "$.period.start", "$.performedPeriod.start", "$.billablePeriod.start", "$.date",
                       "$.issued", "$.authoredOn", "$.recordedDate"))
           .withColumn("effective_ts", F.expr("try_cast(effective_raw as timestamp)"))
           .withColumn("status", _first("$.status", "$.clinicalStatus.coding[0].code"))
           .withColumn("code_system", _first("$.code.coding[0].system", "$.vaccineCode.coding[0].system",
                       "$.medicationCodeableConcept.coding[0].system", "$.suppliedItem.itemCodeableConcept.coding[0].system",
                       "$.type[0].coding[0].system", "$.type.coding[0].system"))
           .withColumn("code", _first("$.code.coding[0].code", "$.vaccineCode.coding[0].code",
                       "$.medicationCodeableConcept.coding[0].code", "$.suppliedItem.itemCodeableConcept.coding[0].code",
                       "$.type[0].coding[0].code", "$.type.coding[0].code"))
           .withColumn("code_display", _first("$.code.coding[0].display", "$.vaccineCode.coding[0].display",
                       "$.medicationCodeableConcept.coding[0].display", "$.suppliedItem.itemCodeableConcept.coding[0].display",
                       "$.type[0].coding[0].display", "$.type.coding[0].display"))
           .withColumn("value_number", F.expr("try_cast(get_json_object(resource_json, '$.valueQuantity.value') as double)"))
           .withColumn("value_unit", jget("$.valueQuantity.unit"))
           .withColumn("value_text", _first("$.valueString", "$.valueCodeableConcept.text"))
           .withColumn("file_name", F.regexp_extract("path", r"([^/]+)$", 1))
           .withColumn("bundle_patient_id", F.when(F.regexp_extract("file_name", UUID_RE + r"\.json$", 1) == "", None)
                                             .otherwise(F.regexp_extract("file_name", UUID_RE + r"\.json$", 1)))
           .withColumn("ingest_date", F.coalesce(F.to_date(F.regexp_extract("path", r"(\d{4}-\d{2}-\d{2})", 1)),
                                                 F.to_date("modificationTime")))
           .withColumnRenamed("path", "source_file")
           .withColumnRenamed("modificationTime", "file_modified_ts"))
    return df.select("ingest_date", "source_file", "file_name", "file_modified_ts", "bundle_patient_id",
                     "entry_index", "full_url", "request_method", "request_url",
                     "resource_type", "resource_id", "patient_id", "encounter_id",
                     "effective_raw", "effective_ts", "status", "code_system", "code", "code_display",
                     "value_number", "value_unit", "value_text", "resource_json")


def write_file_quarantine(bad_files, run_id, batch_num):
    (bad_files.select(
        F.lit(run_id).alias("run_id"), F.lit(int(batch_num)).alias("batch_num"),
        F.lit(TABLE_NAME).alias("table_name"),
        F.coalesce(F.to_date(F.regexp_extract("path", r"(\d{4}-\d{2}-\d{2})", 1)),
                   F.to_date("modificationTime")).alias("ingest_date"),
        F.lit("FILE").alias("record_type"),
        F.array(F.lit("invalid_bundle")).alias("failed_rules"),
        F.lit("invalid_bundle").alias("quarantine_reason"),
        F.col("path").alias("record_key"), F.col("path").alias("source_file"),
        F.to_json(F.struct("bundle_type", "file_chars", "modificationTime")).alias("row_json"),
        F.current_timestamp().alias("quarantine_ts"))
     .write.format("delta").mode("append").saveAsTable(T_QUARANTINE))


def merge_fhir(spark, good, cfg):
    table, keys = f"{SILVER}.{cfg['target_table']}", cfg["merge_keys"]
    p = paths(cfg["target_table"])
    good = good.drop(*[c for c in good.columns if c.startswith("_ref_") or c == "_failed_rules"])
    batch_id = str(uuid.uuid4())
    run_ts = spark.sql("SELECT current_timestamp() AS t").first()["t"]
    biz = [c for c in good.columns if c not in ("ingest_date", "file_modified_ts", "source_file", "file_name", "effective_raw")]

    w = Window.partitionBy(*keys).orderBy(F.col("file_modified_ts").desc(), F.col("ingest_date").desc())
    src = (good.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "effective_raw")
           .withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in biz]), 256))
           .withColumn("silver_batch_id", F.lit(batch_id))
           .withColumn("created_ts", F.lit(run_ts))
           .withColumn("silver_ingestion_timestamp", F.lit(run_ts)))

    if not spark.catalog.tableExists(table):
        (src.limit(0).write.format("delta").option("path", p["table_path"])
            .option("delta.enableDeletionVectors", "false").saveAsTable(table))

    tgt = {f.name: f.dataType for f in spark.table(table).schema.fields}
    cur = {f.name: f.dataType for f in src.schema.fields}
    changed = [c for c in cur if c in tgt and cur[c] != tgt[c]]
    assert not changed, f"Type changes need a manual decision: {changed}"
    new_cols = [c for c in cur if c not in tgt]
    if new_cols:
        ddl = ", ".join(f"`{c}` {cur[c].simpleString()}" for c in new_cols)
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({ddl})")
        print("Added columns:", new_cols)
    for c in [c for c in tgt if c not in cur]:
        src = src.withColumn(c, F.lit(None).cast(tgt[c]))

    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    (DeltaTable.forName(spark, table).alias("t").merge(src.alias("s"), on)
        .whenMatchedUpdate(
            condition="t.row_hash <> s.row_hash AND s.file_modified_ts >= t.file_modified_ts",
            set={c: f"s.`{c}`" for c in src.columns if c != "created_ts"})
        .whenNotMatchedInsertAll().execute())


def make_fhir_processor(cfg, run_id):
    keys = cfg["merge_keys"]

    def process_batch(batch_df, batch_num):
        spark = batch_df.sparkSession
        if batch_df.isEmpty():
            print(f"[batch {batch_num}] empty, skipped"); return

        b = parse_bundles(batch_df)
        bad_files = b.where(F.expr(BAD_FILE_COND)).select("path", "modificationTime", "bundle_type", "file_chars")
        bad_files_n = bad_files.count()
        if bad_files_n:
            write_file_quarantine(bad_files, run_id, batch_num)

        df = extract_resources(explode_entries(b)).cache()
        total = df.count()
        if total == 0:
            print(f"[batch {batch_num}] no resources (bad files: {bad_files_n})")
            log_run(spark, run_id, TABLE_NAME, "BATCH_DONE", 0, 0, 0)
            df.unpersist(); return

        rules = load_rules(spark, TABLE_NAME)
        flagged, is_bad, names, meta, orig_cols = apply_rules(spark, df, rules, keys)
        flagged = flagged.cache()
        counts = rule_counts(flagged, names)
        write_results(spark, results_rows(counts, names, meta), run_id, batch_num, TABLE_NAME)

        good, bad = flagged.where(~is_bad), flagged.where(is_bad)
        bad_n = bad.count()
        if bad_n:
            write_quarantine(bad.withColumn("source_path", F.col("source_file")), orig_cols,
                             run_id, batch_num, TABLE_NAME, keys, "ROW")

        fail_rules = {n for n, (_, a) in meta.items() if a == "FAIL"}
        hit = [n for r in counts for i, n in enumerate(names) if n in fail_rules and int(r[f"r{i}"]) > 0]
        if hit:
            raise RuntimeError(f"FAIL-action rules triggered: {sorted(set(hit))}")

        merge_fhir(spark, good, cfg)
        log_run(spark, run_id, TABLE_NAME, "BATCH_DONE", total, total - bad_n, bad_n)
        print(f"[batch {batch_num}] resources: {total} | loaded: {total - bad_n} | quarantined rows: {bad_n} | bad files: {bad_files_n}")
        flagged.unpersist(); df.unpersist()
    return process_batch


def run_fhir(spark, dbutils, reset=False):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    cfg = get_cfg(spark, TABLE_NAME)
    p = paths(cfg["target_table"])
    if reset:
        spark.sql(f"DROP TABLE IF EXISTS {SILVER}.{cfg['target_table']}")
        for x in (p["table_path"], p["ckpt"], p["schema_loc"]): dbutils.fs.rm(x, True)
        for t in (T_RESULTS, T_QUARANTINE, T_RUNLOG):
            spark.sql(f"DELETE FROM {t} WHERE table_name = '{TABLE_NAME}'")
        print("Reset done")

    run_id = str(uuid.uuid4())
    log_run(spark, run_id, TABLE_NAME, "STARTED")
    try:
        (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "binaryFile")
            .option("cloudFiles.schemaLocation", p["schema_loc"])
            .option("cloudFiles.maxFilesPerTrigger", "25")
            .option("pathGlobFilter", cfg["file_glob"])
            .option("recursiveFileLookup", "true")
            .load(f"{lake('bronze')}/{cfg['source_folder']}/")
            .writeStream.foreachBatch(make_fhir_processor(cfg, run_id))
            .option("checkpointLocation", p["ckpt"])
            .trigger(availableNow=True).start().awaitTermination())
        log_run(spark, run_id, TABLE_NAME, "SUCCEEDED")
    except Exception as e:
        log_run(spark, run_id, TABLE_NAME, "FAILED", err=str(e)[:2000])
        raise
    return run_id
