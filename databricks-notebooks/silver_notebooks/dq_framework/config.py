CATALOG = "hdp_dev"
ACCT    = "prathamstg"
lake    = lambda c: f"abfss://{c}@{ACCT}.dfs.core.windows.net"

OPS, SILVER = f"{CATALOG}.ops", f"{CATALOG}.silver"
T_TABLE_CFG  = f"{OPS}.silver_table_config"
T_RULES      = f"{OPS}.dq_rule_config"
T_RESULTS    = f"{OPS}.dq_results"
T_QUARANTINE = f"{OPS}.dq_quarantine"
T_RUNLOG     = f"{OPS}.dq_run_log"
T_CODE_FIXES = f"{OPS}.procedure_code_fixes"

def paths(table):
    return dict(
        table_path = f"{lake('silver')}/{table}",
        ckpt       = f"{lake('silver')}/_checkpoints/{table}",
        schema_loc = f"{lake('silver')}/_schemas/{table}",
    )
