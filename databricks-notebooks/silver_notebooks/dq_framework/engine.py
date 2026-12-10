from pyspark.sql import functions as F
from pyspark.sql.window import Window
from .config import T_RULES

def load_rules(spark, table, stage="POST_LOAD"):
    rows = (spark.table(T_RULES)
            .where(f"table_name = '{table}' AND is_active AND rule_stage = '{stage}'").collect())
    return [r.asDict() for r in rows]

def apply_rules(spark, df, rules, merge_keys):
    orig_cols = df.columns
    conds, meta = {}, {}
    for r in rules:
        name = r["rule_name"]
        meta[name] = (r["severity"], r["action"])
        if r["rule_type"] == "REFERENTIAL":
            k = f"_ref_{r['rule_id']}"
            parent = spark.table(r["ref_table"]).select(F.col(r["ref_column"]).alias(k)).distinct()
            df = df.join(parent, df[r["column_name"]] == parent[k], "left")
            conds[name] = F.col(r["column_name"]).isNotNull() & F.col(k).isNull()
        else:
            conds[name] = F.coalesce(F.expr(r["fail_expr"]), F.lit(False))

    w = Window.partitionBy(*merge_keys)
    conds["duplicate_key_in_batch"] = F.count(F.lit(1)).over(w) > 1
    meta["duplicate_key_in_batch"] = ("LOW", "WARN")

    df = df.withColumn("_failed_rules",
                       F.array_compact(F.array(*[F.when(c, F.lit(n)) for n, c in conds.items()])))
    block = [n for n, (_, a) in meta.items() if a in ("QUARANTINE", "FAIL")]
    is_bad = (F.size(F.array_intersect(F.col("_failed_rules"), F.array(*[F.lit(n) for n in block]))) > 0
              if block else F.lit(False))
    return df, is_bad, list(conds), meta, orig_cols

def rule_counts(df, rule_names):
    agg = df.groupBy("ingest_date").agg(
        F.count(F.lit(1)).alias("_total"),
        *[F.count(F.when(F.array_contains("_failed_rules", n), 1)).alias(f"r{i}") for i, n in enumerate(rule_names)])
    return agg.collect()

def results_rows(counts, rule_names, meta):
    out = []
    for r in counts:
        for i, n in enumerate(rule_names):
            sev, act = meta[n]
            failed, total = int(r[f"r{i}"]), int(r["_total"])
            status = "PASSED" if failed == 0 else ("WARN" if act == "WARN" else "FAILED")
            out.append((r["ingest_date"], n, sev, act, failed, total,
                        round(100.0 * failed / total, 4) if total else 0.0, status))
    return out
