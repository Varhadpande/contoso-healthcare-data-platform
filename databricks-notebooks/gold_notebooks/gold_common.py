from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG   = "hdp_dev"
ACCT      = "prathamstg"
SILVER    = f"{CATALOG}.silver"
GOLD      = f"{CATALOG}.gold"
WM_TABLE  = f"{CATALOG}.ops.gold_watermarks"
FAR_PAST   = "1900-01-01 00:00:00"
FAR_FUTURE = "9999-12-31 00:00:00"
lake = lambda c: f"abfss://{c}@{ACCT}.dfs.core.windows.net"


# ---------------------------------------------------------------- basics
def silver(spark, name):
    return spark.table(f"{SILVER}.{name}")

def sk(*cols):
    """Stable surrogate key: the same business key gives the same key on every run."""
    return F.xxhash64(*[F.col(c).cast("string") for c in cols])

def date_key(c):
    return F.date_format(F.col(c), "yyyyMMdd").cast("int")

def row_hash(cols):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]), 256)

def add_unknown(df, key_col, **values):
    """Append one Unknown member (key -1) so facts never lose rows on a missing dimension."""
    cols = []
    for f in df.schema.fields:
        if f.name == key_col:
            cols.append(F.lit(-1).cast(f.dataType).alias(f.name))
        elif f.name in values:
            cols.append(F.lit(values[f.name]).cast(f.dataType).alias(f.name))
        else:
            cols.append(F.lit(None).cast(f.dataType).alias(f.name))
    return df.unionByName(df.sparkSession.range(1).select(*cols))

def save_gold(spark, df, name):
    """Full overwrite of an external Delta table in the gold container."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .option("path", f"{lake('gold')}/{name}").saveAsTable(f"{GOLD}.{name}"))
    n = spark.table(f"{GOLD}.{name}").count()
    print(f"{GOLD}.{name}: {n} rows written (full overwrite)")
    return n

def drop_if_legacy(spark, name, required_col):
    full = f"{GOLD}.{name}"
    if spark.catalog.tableExists(full) and required_col not in spark.table(full).columns:
        print(f"{full}: legacy schema (no {required_col}), dropping and rebuilding")
        spark.sql(f"DROP TABLE {full}")
        return True
    return False


# ---------------------------------------------------------------- watermarks + change feed
def ensure_watermark_table(spark):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {WM_TABLE} (
        gold_table STRING, source_table STRING, source_table_id STRING, last_version BIGINT,
        last_mode STRING, rows_processed BIGINT, updated_ts TIMESTAMP)""")

def table_info(spark, source):
    name = f"{SILVER}.{source}"
    tid = spark.sql(f"DESCRIBE DETAIL {name}").first()["id"]
    ver = int(spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"])
    return tid, ver

def get_watermark(spark, gold_table, source):
    r = (spark.table(WM_TABLE).where(f"gold_table = '{gold_table}' AND source_table = '{source}'").first())
    return (r["source_table_id"], int(r["last_version"])) if r else None

def set_watermark(spark, gold_table, source, table_id, version, mode, rows):
    spark.sql(f"""MERGE INTO {WM_TABLE} t USING (SELECT '{gold_table}' AS gold_table, '{source}' AS source_table,
        '{table_id}' AS source_table_id, {int(version)}L AS last_version, '{mode}' AS last_mode,
        {int(rows)}L AS rows_processed, current_timestamp() AS updated_ts) s
        ON t.gold_table = s.gold_table AND t.source_table = s.source_table
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

def read_changes(spark, source, keys, gold_table, full_refresh=False):
    """Returns (df, mode, table_id, version). mode: FULL (snapshot), INCR (change feed), SKIP (nothing new)."""
    name = f"{SILVER}.{source}"
    tid, cur = table_info(spark, source)
    wm = get_watermark(spark, gold_table, source)
    if full_refresh or wm is None or wm[0] != tid or cur < wm[1]:
        return spark.read.option("versionAsOf", cur).table(name), "FULL", tid, cur
    if cur == wm[1]:
        return None, "SKIP", tid, cur
    df = (spark.read.format("delta").option("readChangeFeed", "true")
          .option("startingVersion", wm[1] + 1).option("endingVersion", cur).table(name)
          .where("_change_type IN ('insert', 'update_postimage')"))
    w = Window.partitionBy(*keys).orderBy(F.col("_commit_version").desc())
    df = (df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .drop("_rn", "_change_type", "_commit_version", "_commit_timestamp"))
    return df, "INCR", tid, cur


# ---------------------------------------------------------------- loaders
def load_upsert(spark, df, name, key, mode, unknown=None):
    """Type 1 dimensions and facts: FULL overwrites, INCR merges on the key."""
    full = f"{GOLD}.{name}"
    df = df.cache()
    rows = df.count()
    if mode == "FULL":
        out = add_unknown(df, key, **unknown) if unknown is not None else df
        save_gold(spark, out, name)
    else:
        if not spark.catalog.tableExists(full):
            raise Exception(f"{full} is missing. Run with full_refresh = true.")
        (DeltaTable.forName(spark, full).alias("t").merge(df.alias("s"), f"t.`{key}` = s.`{key}`")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        print(f"{full}: {rows} changed rows merged")
    df.unpersist()
    return rows


def scd2_merge(spark, src, name, bk, key_col, scd2_cols, scd1_cols, unknown=None):
    """Hybrid SCD: Type 2 on scd2_cols (new version), Type 1 on scd1_cols (overwrite current row).
    src needs: bk, scd2_cols, scd1_cols and _eff_ts (effective timestamp of a change)."""
    full = f"{GOLD}.{name}"
    attrs = scd2_cols + scd1_cols
    order = [key_col, bk] + attrs + ["valid_from", "valid_to", "is_current", "scd2_hash", "scd1_hash", "gold_loaded_ts"]
    drop_if_legacy(spark, name, "valid_from")

    s = (src.withColumn("_h2", row_hash(scd2_cols)).withColumn("_h1", row_hash(scd1_cols))).cache()
    total = s.count()

    def as_dim_rows(df, valid_from):
        return df.select(
            F.xxhash64(F.col(bk).cast("string"), valid_from.cast("string")).alias(key_col),
            F.col(bk), *[F.col(c) for c in attrs],
            valid_from.alias("valid_from"),
            F.lit(FAR_FUTURE).cast("timestamp").alias("valid_to"),
            F.lit(True).alias("is_current"),
            F.col("_h2").alias("scd2_hash"), F.col("_h1").alias("scd1_hash"),
            F.current_timestamp().alias("gold_loaded_ts"))

    far_past = F.lit(FAR_PAST).cast("timestamp")
    if not spark.catalog.tableExists(full):
        rows = as_dim_rows(s, far_past)
        if unknown is not None:
            rows = add_unknown(rows, key_col, valid_from=FAR_PAST, valid_to=FAR_FUTURE,
                               is_current=True, **unknown)
        save_gold(spark, rows, name)
        s.unpersist()
        return {"rows": total, "new": total, "new_version": 0, "scd1": 0}

    cur = (spark.table(full).where("is_current")
           .select(F.col(bk).alias("_bk"), F.col("scd2_hash").alias("_c2"), F.col("scd1_hash").alias("_c1")))
    j = s.join(cur, s[bk] == cur["_bk"], "left")
    new  = j.where("_bk IS NULL")
    chg2 = j.where("_bk IS NOT NULL AND _c2 <> _h2")
    chg1 = j.where("_bk IS NOT NULL AND _c2 = _h2 AND _c1 <> _h1")

    def stage(df, merge_key, change, valid_from):
        return (as_dim_rows(df, valid_from)
                .withColumn("_merge_key", merge_key).withColumn("_change", F.lit(change)))

    nullkey = F.lit(None).cast("string")
    staged = (stage(new, nullkey, "NEW", far_past)
              .unionByName(stage(chg2, F.col(bk).cast("string"), "CLOSE", F.col("_eff_ts")))
              .unionByName(stage(chg2, nullkey, "NEW_VERSION", F.col("_eff_ts")))
              .unionByName(stage(chg1, F.col(bk).cast("string"), "SCD1", F.col("_eff_ts")))).cache()
    counts = {r["_change"]: r["count"] for r in staged.groupBy("_change").count().collect()}

    set_scd1 = {c: f"s.`{c}`" for c in scd1_cols}
    set_scd1.update({"scd1_hash": "s.scd1_hash", "gold_loaded_ts": "s.gold_loaded_ts"})
    (DeltaTable.forName(spark, full).alias("t")
        .merge(staged.alias("s"), f"t.`{bk}` = s._merge_key AND t.is_current = true")
        .whenMatchedUpdate(condition="s._change = 'CLOSE'", set={"is_current": "false", "valid_to": "s.valid_from"})
        .whenMatchedUpdate(condition="s._change = 'SCD1'", set=set_scd1)
        .whenNotMatchedInsert(condition="s._change IN ('NEW', 'NEW_VERSION')",
                              values={c: f"s.`{c}`" for c in order})
        .execute())
    staged.unpersist(); s.unpersist()
    stats = {"rows": total, "new": counts.get("NEW", 0), "new_version": counts.get("NEW_VERSION", 0),
             "scd1": counts.get("SCD1", 0)}
    print(f"{full}: {stats}")
    return stats


def asof_key(df, dim, bk_col, ts_col, dim_key, out_col, dim_bk=None):
    """Point-in-time join to an SCD2 dimension: the version valid at ts_col. Unmatched becomes -1.
    bk_col is the id column in df; dim_bk is the id column in the dimension (defaults to bk_col)."""
    dim_bk = dim_bk or bk_col
    d = dim.select(F.col(dim_bk).alias("_bk"), F.col("valid_from").alias("_vf"),
                   F.col("valid_to").alias("_vt"), F.col(dim_key).alias(out_col))
    cond = ((F.col(bk_col) == F.col("_bk")) & (F.col(ts_col) >= F.col("_vf")) & (F.col(ts_col) < F.col("_vt")))
    j = df.join(F.broadcast(d), cond, "left").drop("_bk", "_vf", "_vt")
    return j.withColumn(out_col, F.coalesce(F.col(out_col), F.lit(-1).cast("long")))


def check_key(spark, name, key):
    t = spark.table(f"{GOLD}.{name}")
    total, distinct = t.count(), t.select(key).distinct().count()
    nulls = t.where(F.col(key).isNull()).count()
    return dict(table=name, rows=total, distinct_keys=distinct, null_keys=nulls, ok=(total == distinct and nulls == 0))
