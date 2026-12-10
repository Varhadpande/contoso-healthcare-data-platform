from pyspark.sql import functions as F

SCI_RE = r"^[0-9]+[.]?[0-9]*E[+-]?[0-9]+$"

def clean_and_type(raw, cfg):
    df = raw
    if "_rescued_data" in df.columns:
        n = df.where(F.col("_rescued_data").isNotNull()).count()
        if n: print(f"WARNING: {n} rows have _rescued_data")
        df = df.drop("_rescued_data")

    path_date = F.to_date(F.regexp_extract("source_path", r"(\d{4}-\d{2}-\d{2})", 1))
    df = df.withColumn("ingest_date", F.coalesce(
        path_date, F.to_date(F.expr("try_cast(bronze_ingestion_timestamp as timestamp)"))))

    for c in [c for c in df.columns if c not in ("ingest_date", "source_path")]:
        s = F.trim(F.col(c).cast("string"))
        df = df.withColumn(c, F.when(s == "", None).otherwise(s))
    for c in df.columns:
        if not c.startswith("bronze") and c != c.lower():
            df = df.withColumnRenamed(c, c.lower())
    for old, new in (cfg["rename_map"] or {}).items():
        df = df.withColumnRenamed(old, new)

    has = lambda cols: [c for c in (cols or []) if c in df.columns]
    T, D, DB = has(cfg["ts_cols"]), has(cfg["date_cols"]), has(cfg["double_cols"])
    M, I, U  = has(cfg["money_cols"]), has(cfg["int_cols"]), has(cfg["upper_cols"])
    wanted = set((cfg["ts_cols"] or []) + (cfg["date_cols"] or []) + (cfg["double_cols"] or [])
                 + (cfg["money_cols"] or []) + (cfg["int_cols"] or []))
    missing = wanted - set(T + D + DB + M + I)
    if missing: print("Config columns not in file:", missing)

    typed = T + D + DB + M + I + ["bronze_ingestion_timestamp"]
    before = df.agg(*[F.count(c).alias(c) for c in typed]).first().asDict()
    fmt = cfg["ts_fmt"]
    for c in T:  df = df.withColumn(c, F.expr(f'coalesce(try_to_timestamp(`{c}`, "{fmt}"), try_to_timestamp(`{c}`))'))
    for c in D:  df = df.withColumn(c, F.expr(f"coalesce(try_to_date(`{c}`, 'yyyy-MM-dd'), try_to_date(`{c}`, 'M/d/yyyy'), cast(try_to_timestamp(`{c}`) as date))"))
    for c in DB: df = df.withColumn(c, F.expr(f"try_cast(`{c}` as double)"))
    for c in M:  df = df.withColumn(c, F.expr(f"try_cast(`{c}` as decimal(18,2))"))
    for c in I:  df = df.withColumn(c, F.expr(f"try_cast(`{c}` as bigint)"))
    for c in U:  df = df.withColumn(c, F.upper(F.col(c)))
    df = df.withColumn("bronze_ingestion_timestamp", F.expr("try_cast(bronze_ingestion_timestamp as timestamp)"))
    after = df.agg(*[F.count(c).alias(c) for c in typed]).first().asDict()
    lost = {c: before[c] - after[c] for c in typed if before[c] != after[c]}
    assert not lost, f"Parsing lost values: {lost}"
    assert df.where(F.col("ingest_date").isNull()).count() == 0, "Could not derive ingest_date"
    return df
