import uuid
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from .config import SILVER, paths

def merge_to_silver(spark, good, cfg):
    table, keys = f"{SILVER}.{cfg['target_table']}", cfg["merge_keys"]
    p = paths(cfg["target_table"])
    internal = [c for c in good.columns if c.startswith("_ref_") or c == "_failed_rules"]
    good = good.drop(*internal)
    batch_id = str(uuid.uuid4())
    run_ts = spark.sql("SELECT current_timestamp() AS t").first()["t"]
    biz = [c for c in good.columns if not c.startswith("bronze_") and c not in ("ingest_date", "source_path")]

    w = Window.partitionBy(*keys).orderBy(F.col("bronze_ingestion_timestamp").desc(), F.col("ingest_date").desc())
    src = (good.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "source_path")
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
            condition="t.row_hash <> s.row_hash AND s.bronze_ingestion_timestamp >= t.bronze_ingestion_timestamp",
            set={c: f"s.`{c}`" for c in src.columns if c != "created_ts"})
        .whenNotMatchedInsertAll().execute())
