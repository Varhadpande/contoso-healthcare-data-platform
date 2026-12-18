# Healthcare Data Platform (HDP)

> A governed healthcare data platform on Azure that ingests clinical and claims data with metadata-driven ADF pipelines, refines it through Databricks bronze, silver and gold layers on Delta Lake and Unity Catalog, and serves it to Power BI through Synapse serverless SQL.

![Azure](https://img.shields.io/badge/Azure-ADF%20%7C%20ADLS%20%7C%20Synapse-0078D4)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog-FF3621)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-CDF%20%7C%20SCD2-00ADD4)
![Power BI](https://img.shields.io/badge/Power%20BI-DAX%20%7C%20Import-F2C811)

## Table of contents
1. [Overview](#1-overview)
2. [Architecture](#2-architecture)
3. [Tech stack](#3-tech-stack)
4. [Repository structure](#4-repository-structure)
5. [Environment and naming](#5-environment-and-naming)
6. [Component 1: ADF ingestion](#6-component-1-adf-ingestion)
7. [Component 2: Bronze layer](#7-component-2-bronze-layer)
8. [Component 3: Silver layer and data quality framework](#8-component-3-silver-layer-and-data-quality-framework)
9. [Component 4: Gold layer](#9-component-4-gold-layer)
10. [Component 5: Synapse serverless SQL](#10-component-5-synapse-serverless-sql)
11. [Component 6: Power BI](#11-component-6-power-bi)
12. [Component 7: Orchestration](#12-component-7-orchestration)
13. [Setup guide](#13-setup-guide)
14. [Operations runbook](#14-operations-runbook)
15. [Validation numbers](#15-validation-numbers)
16. [Troubleshooting](#16-troubleshooting)
17. [Known limitations and roadmap](#17-known-limitations-and-roadmap)

---

## 1. Overview

HDP turns raw EHR, FHIR and claims data into audited, analytics-ready reporting. The design goals are:

- **Metadata-driven ingestion:** adding a source means adding a configuration row, not building a new pipeline.
- **Layered quality control:** every silver load validates rows against named rules, quarantines failures and logs results.
- **Incremental, idempotent processing:** Auto Loader checkpoints in silver, Delta Change Data Feed (CDF) with watermarks in gold, and merges keyed on business keys.
- **History where it matters:** patient and provider dimensions keep SCD Type 2 history, and facts point to the dimension version valid at the event date.
- **Simple serving:** Power BI reads a star schema and pre-aggregated marts through Synapse serverless SQL views.

## 2. Architecture

```
Sources: EHR extracts, FHIR bundles, claims, reference files
        |
        v
Azure Data Factory   (metadata-driven; Azure SQL: pipeline_config, pipeline_run_logs, usp_start_log, usp_end_log)
        |
        v
ADLS Gen2 (prathamstg)        BRONZE  raw files + lineage columns
        |
        v   Databricks notebooks (Auto Loader, DQ rules, quarantine, MERGE)
Unity Catalog hdp_dev.silver  SILVER  11 typed, validated Delta tables
        |
        v   Databricks notebooks (CDF incremental, SCD2, facts, marts)
Unity Catalog hdp_dev.gold    GOLD    5 dimensions, 6 facts, 5 marts
        |
        v
Synapse serverless SQL (database hdp_gold; views over Delta in the gold container)
        |
        v
Power BI (Import mode; star schema, DAX measures, 5 report pages)

Orchestration: Databricks Workflow job `hdp_dev_daily_pipeline`, started by ADF.
```

## 3. Tech stack

| Layer | Technology |
|---|---|
| Ingestion | Azure Data Factory, Azure SQL (control tables) |
| Storage | ADLS Gen2, Delta Lake |
| Processing | Azure Databricks (PySpark, Auto Loader, Structured Streaming `availableNow`) |
| Governance | Unity Catalog (catalog, schemas, external locations) |
| Serving | Azure Synapse serverless SQL pool |
| BI | Power BI Desktop and service (Import mode, DAX) |

## 4. Repository structure

Suggested layout. Adjust the paths to match your repo.

```
.
├── README.md
├── adf/                         # ADF pipeline, dataset and linked service JSON (exported)
├── databricks-notebooks/
│   ├── silver_notebooks/
│   │   ├── 01_bronze_to_silver_claims_AL
│   │   ├── 02_bronze_silver_ehr_patients
│   │   ├── 02_bronze_to_silver_ehr_encounters
│   │   ├── 02_bronze_to_silver_ehr_conditions
│   │   ├── 02_bronze_to_silver_ehr_medications
│   │   ├── 02_bronze_to_silver_ehr_observations
│   │   ├── 02_bronze_to_silver_ehr_procedures
│   │   ├── 03_bronze_to_silver_providers
│   │   ├── 03_bronze_to_silver_payers
│   │   ├── 03_bronze_to_silver_organizations
│   │   ├── 04_bronze_to_silver_ehr_fhir
│   │   └── 05_dq_monitoring
│   └── gold_notebooks/
│       ├── gold_common.py
│       ├── 09_gold_setup
│       ├── 10_gold_dimensions
│       ├── 11_gold_facts
│       └── 12_gold_marts
├── databricks-jobs/
│   └── hdp_dev_daily_pipeline.json
├── synapse/
│   └── create_views.sql
└── powerbi/
    └── hdp_dev_reporting.pbix   # or model documentation
```

## 5. Environment and naming

| Item | Value |
|---|---|
| Storage account | `prathamstg` (bronze, silver and `gold` containers) |
| Unity Catalog catalog | `hdp_dev` with schemas `bronze`, `silver`, `gold`, `ops` |
| External locations | `hdp_dev_bronze`, `hdp_dev_silver`, `hdp_dev_gold` and others |
| Gold storage path | `abfss://gold@prathamstg.dfs.core.windows.net/<table_name>` |
| Synapse workspace | `pratham-hdp-synapse` |
| Synapse database | `hdp_gold` (collation `Latin1_General_100_BIN2_UTF8`) |
| Time zone | Notebooks set `spark.sql.session.timeZone = UTC` |

> Some silver notebooks may still reference an earlier catalog name (`hdp`) in their configuration. Make sure the catalog in every notebook matches your target catalog.

## 6. Component 1: ADF ingestion

**What it does:** copies source files into the bronze zone of ADLS and records every run.

**How it works**
- Pipelines are driven by rows in the Azure SQL table `pipeline_config`. Each row describes one source to load.
- At the start of a run, `usp_start_log` writes a row to `pipeline_run_logs`. At the end, `usp_end_log` updates it with status and counts.
- Bronze folders include `claims` (dated sub-folders such as `claims/2026-12-06`), `ehr`, `ehr_fhir` and `reference`.
- Every bronze row carries lineage columns: `bronze_ingestion_timestamp`, `bronze_source_file`, `bronze_batch_id`.

**Why metadata-driven:** one pipeline handles every source. A new source is a new configuration row.

## 7. Component 2: Bronze layer

**What it holds:** raw, unmodified source data in Parquet or files, partitioned by ingest date in the path (`yyyy-MM-dd`). The silver notebooks read the ingest date from the file path, so every file path must contain one.

**Rules**
- No transformation here, only lineage columns.
- Bronze is the replay source: silver can be rebuilt from it at any time.

## 8. Component 3: Silver layer and data quality framework

### 8.1 Tables (11)
`claims`, `conditions`, `encounters`, `fhir_resources`, `medications`, `observations`, `organizations`, `patients`, `payers`, `procedures`, `providers`.

All silver tables keep lineage fields and `silver_batch_id`. Silver tables are created with deletion vectors disabled.

### 8.2 Notebook template
Each `*_bronze_to_silver_*` notebook uses the same structure. To reuse it for a new file, change only the CONFIG block and the `build_rules` function.

**CONFIG block:** source folder and file glob, target table, DQ name, merge keys, column renames, and the lists of timestamp, date, double, money and integer columns.

### 8.3 Processing flow
1. **Pre-flight checks:** the notebook lists the matching files, asserts every path has an ingest date, confirms configured columns exist, and checks that the merge key is unique.
2. **Auto Loader:** reads new files with checkpointing and `trigger(availableNow=True)`, so a run processes only unseen files and then stops. Schema evolution adds new bronze columns, and the notebook is re-run once.
3. **Clean and type:** trims strings, converts empty values to null, lowercases column names, applies renames, and parses types with `try_cast`. The load fails if parsing would lose any non-empty value.
4. **DQ rules:** each rule is a boolean condition that is true when the row fails. A null result counts as a pass. Results per ingest date are written to `ops.dq_results` (`ingest_date`, `table_name`, `rule`, `failed`, `total`, `run_ts`). Rows for the same dates are replaced on rerun.
5. **Quarantine:** rows failing at least one rule are appended to a quarantine Delta path with the batch number and are not loaded into silver.
6. **Deduplicate and hash:** one row is kept per merge key (the newest by ingestion time), and a `row_hash` (SHA-256 of the business columns) is computed.
7. **Schema drift check:** new columns are added with `ALTER TABLE`, missing columns are filled with null, and a type change stops the load.
8. **MERGE:** updates a row only when `row_hash` changed and the incoming row is not older, and inserts new keys. The merge is null-safe where the key can contain nulls.

Reruns are idempotent: the checkpoint skips processed files, and the merge skips unchanged rows.

### 8.4 DQ rules by table (examples)
| Table | Rules |
|---|---|
| patients | `patient_id` not null, birthdate not null, birth not in the future, death after birth, gender is M or F |
| encounters | id, patient and start not null, start not in the future, stop after start, costs non-negative, payer coverage not above total claim cost |
| conditions | patient, encounter, code and start not null, start not in the future, stop after start (null stop means ongoing) |
| procedures | key fields not null, start not in the future, stop after start, base cost non-negative, no unmapped corrupted code |
| observations | patient, code and date not null, encounter present, date not in the future, code not in scientific notation, numeric values parse |

### 8.5 Special handling
- **Procedure code repair:** some codes were corrupted into scientific notation by Excel (for example `4.28E14`). Mapped codes are replaced with numeric placeholders (`9990000001` and up) from the reference table `ref.procedure_code_fixes`. The row gets `code_repaired = true`, the original is kept in `original_procedure_code`, and the code system becomes `HDP-SYNTHETIC`. Unmapped corrupted codes are quarantined, and every repaired row is also copied to quarantine for audit.
- **Observations:** `observation_value` keeps the original text; `observation_value_numeric` holds the number when it parses.
- **Conditions:** the table has no ID column, so a check proves the composite key (patient, encounter, code, start) is unique before loading.
- **FHIR:** `fhir_resources` loads bundle files. It has 162,315 rows from 100 bundle files with 162,315 distinct keys, and its 100 Patient resources all match `silver.patients`.
- **Reset widget:** `reset = true` drops the table, checkpoint, schema folder, quarantine and the table's DQ rows. Use it only in development.

### 8.6 Monitoring
`ops.dq_results` is the central record, and `05_dq_monitoring` reads it. Every notebook ends with a verify cell: row count equals distinct keys, schema, Delta history (a rerun should add no new version), and the DQ results.

### 8.7 Key data notes
- Claims join to encounters through `appointment_id` (all 117,775 claims matched).
- Claims contain outstanding balances but no charge or paid amount. Costs and coverage are on encounters.

## 9. Component 4: Gold layer

Gold notebooks live in `gold_notebooks` and share helpers from `gold_common.py`.

### 9.1 `gold_common.py`
Shared functions: `read_changes`, `load_upsert`, `save_gold`, `set_watermark`, `ensure_watermark_table`, `asof_key` (point-in-time SCD2 lookup), `sk` (hash key), `date_key` (`yyyyMMdd`), `silver`.

### 9.2 Incremental loading with CDF
- `09_gold_setup` runs once. It creates `hdp_dev.ops.gold_watermarks` and enables Change Data Feed on all 11 silver tables.
- Each gold table stores the silver table version and table ID it last processed.
- The first run is a full snapshot. Later runs read only the changes since the saved version.
- A full refresh happens automatically if the silver table was recreated (table ID changed), or when the `full_refresh` widget is `true`.
- Loads use `MERGE` on a hash key built from the business key, so reruns are idempotent.

### 9.3 Dimensions (`10_gold_dimensions`)
| Table | Type | Details |
|---|---|---|
| `dim_patient` | SCD2 | Selected demographic and address attributes are tracked; others update the current row. Columns `valid_from`, `valid_to`, `is_current`. Age is omitted on purpose because it changes daily |
| `dim_provider` | SCD2 | Selected provider attributes tracked |
| `dim_organization` | Type 1 | Includes an Unknown member (-1) |
| `dim_payer` | Type 1 | Includes an Unknown member (-1) |
| `dim_date` | Generated | 1900-01-01 to 2040-12-31: `date`, `date_key`, `day`, `day_name`, `day_of_week`, `is_weekend`, `month`, `month_name`, `quarter`, `week_of_year`, `year`, `year_month` |

The first version of an SCD2 row starts at `1900-01-01`.

### 9.4 Facts (`11_gold_facts`)
| Fact | Grain | Key points |
|---|---|---|
| `fact_encounter` | encounter | Costs, `patient_cost` (total minus coverage), `duration_minutes`, start and end date keys |
| `fact_claim` | claim | Joined to its encounter through `appointment_id`; outstanding balances, statuses, diagnosis count, encounter cost and coverage |
| `fact_procedure` | procedure | `code_repaired`, `original_procedure_code` |
| `fact_medication` | medication | Costs, `patient_cost`, `dispenses` |
| `fact_condition` | condition | `is_active`, `duration_days` |
| `fact_observation` | observation | Value text and numeric value, units |

Key design:
- `patient_key` and `provider_key` are point-in-time: they point to the SCD2 version valid at the event date.
- Payer and organization keys come from the Type 1 dimensions. A missing match becomes -1.
- Procedures, medications, conditions and observations take provider, payer and organization from their encounter.
- Date keys are `yyyyMMdd` integers joining to `dim_date`.

### 9.5 Marts (`12_gold_marts`)
| Mart | Grain |
|---|---|
| `mart_monthly_encounters` | month by encounter class |
| `mart_payer_performance` | payer by month (cost, coverage rate, claims, outstanding) |
| `mart_top_conditions` | condition code, ranked by occurrences |
| `mart_provider_productivity` | provider by year |
| `mart_patient_360` | one row per current patient |

Marts are rebuilt in full on every run and reconciled to the facts in a verify cell.

### 9.6 Verification built into the notebooks
- Dimensions: row counts, unique keys, Unknown members present.
- Facts: gold rows equal silver rows, keys unique, no orphan `encounter_key`, counts of -1 patient and provider keys.
- Marts: monthly, payer and provider totals equal the facts; `mart_patient_360` has one row per current patient.

## 10. Component 5: Synapse serverless SQL

Serverless SQL reads the gold Delta tables directly from ADLS and exposes them as views. Nothing is copied into Synapse.

### 10.1 Setup
1. Create workspace `pratham-hdp-synapse` with `prathamstg` and the `gold` container as the default data lake.
2. Give the workspace managed identity **Storage Blob Data Reader** on `prathamstg`.
3. In Synapse Studio (Built-in pool):

```sql
CREATE DATABASE hdp_gold COLLATE Latin1_General_100_BIN2_UTF8;
-- switch to hdp_gold
CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<store in Key Vault>';
CREATE DATABASE SCOPED CREDENTIAL synapse_msi WITH IDENTITY = 'Managed Identity';
CREATE EXTERNAL DATA SOURCE gold_lake
WITH (LOCATION = 'https://prathamstg.dfs.core.windows.net/gold', CREDENTIAL = synapse_msi);
CREATE SCHEMA gold;
```

### 10.2 Views
One view per gold table (16 in total), all using this pattern:

```sql
CREATE VIEW gold.fact_encounter AS
SELECT * FROM OPENROWSET(BULK 'fact_encounter', DATA_SOURCE = 'gold_lake', FORMAT = 'DELTA') AS r;
```

### 10.3 Access
```sql
CREATE USER [<group-or-user>] FROM EXTERNAL PROVIDER;
GRANT SELECT ON SCHEMA::gold TO [<group-or-user>];
GRANT REFERENCES ON DATABASE SCOPED CREDENTIAL::synapse_msi TO [<group-or-user>];
```

### 10.4 Delta compatibility
Serverless SQL supports fewer Delta features than Databricks, so gold tables should not use deletion vectors:
1. Set `delta.enableDeletionVectors = false` and run `REORG TABLE ... APPLY (PURGE)` on each gold table.
2. Drop the protocol feature with `ALTER TABLE ... DROP FEATURE deletionVectors TRUNCATE HISTORY`. This takes two runs at least 24 hours apart, because older log versions must expire first.
3. Create new gold tables with deletion vectors off so the workspace default does not turn them back on.

## 11. Component 6: Power BI

### 11.1 Connection
Azure Synapse Analytics SQL connector, server `pratham-hdp-synapse-ondemand.sql.azuresynapse.net`, database `hdp_gold`, **Import** mode. A scheduled refresh in the Power BI service runs after the daily pipeline.

### 11.2 Data model
Relationships are many-to-one, single direction, from each fact to its dimensions.

| Fact | Relationships |
|---|---|
| `fact_encounter` | `patient_key`, `provider_key`, `organization_key`, `payer_key`, `start_date_key` (active), `end_date_key` (inactive) |
| `fact_claim` | `patient_key`, `provider_key`, `primary_payer_key` (active), `secondary_payer_key` (inactive), `service_date_key` |
| `fact_procedure` | patient, provider, organization, payer keys, `start_date_key` |
| `fact_medication` | patient, provider, organization, payer keys, `start_date_key`, `end_date_key` (inactive) |
| `fact_condition` | patient, provider, organization keys, `start_date_key`, `end_date_key` (inactive) |
| `fact_observation` | patient, provider keys, `observation_date_key` |

The marts stay unconnected. `dim_date[date]` is the marked date table. Patient counts use `patient_id`, because `patient_key` changes with each SCD2 version.

### 11.3 Core measures
```dax
Total Encounters = COUNTROWS(fact_encounter)
Total Cost = SUM(fact_encounter[total_claim_cost])
Payer Coverage = SUM(fact_encounter[payer_coverage])
Patient Cost = SUM(fact_encounter[patient_cost])
Coverage Rate = DIVIDE([Payer Coverage], [Total Cost])
Avg Cost per Encounter = DIVIDE([Total Cost], [Total Encounters])
Distinct Patients = DISTINCTCOUNT(dim_patient[patient_id])
Claims = COUNTROWS(fact_claim)
Outstanding Balance = SUM(fact_claim[total_outstanding])
Active Conditions = CALCULATE(COUNTROWS(fact_condition), fact_condition[is_active] = TRUE())
```

### 11.4 Report pages
1. **Executive overview:** KPI cards, cost trend by month, encounters by class, slicers for year, payer and organization.
2. **Payers and costs:** `mart_payer_performance` table, patient cost by payer, cost versus coverage scatter.
3. **Patients and conditions:** top 20 conditions from `mart_top_conditions`, demographics, state and city matrix, drill-through to a patient detail page from `mart_patient_360`.
4. **Providers:** `mart_provider_productivity` table and encounters by specialty.
5. **Readmissions:** 30-day readmission rate by month, hospital, diagnosis group, and cost by payer.

### 11.5 Readmission logic (DAX only)
An index admission is an inpatient encounter with a discharge date. It counts as readmitted if the same patient starts another inpatient encounter 0 to 30 days after discharge. Discharges in the last 30 days of data, and patients who died on or before discharge, are excluded.

The model contains a calculated table `Admissions` (inpatient encounters from `fact_encounter`) with columns `DischargeMonth`, `NextStart`, `DaysToNext`, `NextCost`, `IsEligible` and `IsReadmitted30`. Relationships connect it to the patient, organization, payer and date dimensions.

```dax
Index Admissions = CALCULATE(COUNTROWS(Admissions), Admissions[IsEligible] = TRUE())
Readmissions = CALCULATE(COUNTROWS(Admissions), Admissions[IsReadmitted30] = TRUE())
Readmission Rate = DIVIDE([Readmissions], [Index Admissions])
Readmission Cost = CALCULATE(SUM(Admissions[NextCost]), Admissions[IsReadmitted30] = TRUE())
```

The diagnosis grouping uses the admission's reason description until a `condition_family` mapping exists.

## 12. Component 7: Orchestration

### 12.1 Databricks job `hdp_dev_daily_pipeline`
| Wave | Tasks |
|---|---|
| 1 (parallel) | silver organizations, payers, providers, patients |
| 2 | silver encounters (after wave 1), silver fhir (after patients) |
| 3 (parallel, after encounters) | silver conditions, medications, observations, procedures, claims |
| 4 | gold dimensions (after all silver), then facts, then marts |
| 5 | `dq_monitoring` with `run_if: ALL_DONE`, so it runs even when something upstream failed |

Settings: one retry per notebook task, `max_concurrent_runs = 1` with queueing (so two runs cannot collide on the gold watermarks), job parameter `full_refresh` (default `false`), failure email notification. `09_gold_setup` is excluded because it is a one-time step.

### 12.2 ADF trigger
- A master ADF pipeline runs ingestion, then a **Databricks Job** activity that starts the job and waits for it.
- Authenticate the activity with the ADF managed identity, added to the Databricks workspace with **Can manage run** on the job.
- Pass `full_refresh` as a job parameter. Test that the value arrives in the run.
- Put the schedule trigger on the ADF pipeline only. Leave the job's own schedule paused.

### 12.3 Power BI refresh
Set a scheduled refresh in the Power BI service after the job's normal finish time.

## 13. Setup guide

1. Create the Azure resources: storage account with bronze, silver and gold containers; Databricks workspace; Unity Catalog metastore, storage credential and external locations; ADF; Azure SQL for control tables.
2. In Unity Catalog, create catalog `hdp_dev` and schemas `bronze`, `silver`, `gold`, `ops`.
3. Build the ADF control tables and pipelines, and land the first files in bronze.
4. Run the silver notebooks (reference tables first), then check `ops.dq_results`.
5. Run `09_gold_setup` once.
6. Run `10_gold_dimensions`, `11_gold_facts`, `12_gold_marts` with `full_refresh = false`.
7. Create the Synapse workspace, grant storage access, create `hdp_gold`, the credential, data source and the 16 views.
8. Build or open the Power BI model, connect to Synapse, set the relationships and measures.
9. Create the Databricks job, run it once manually, then add the ADF Databricks Job activity and trigger.

## 14. Operations runbook

| Task | How |
|---|---|
| Daily run | ADF ingestion, then the Databricks job, then the Power BI scheduled refresh |
| Re-run after a failure | Use **Repair run** on the failed job run |
| Full gold rebuild | Run the job with `full_refresh = true`. Do this when a silver table was recreated, or to refresh child facts after encounter changes |
| Rebuild one silver table (dev only) | Set the notebook's `reset` widget to `true` and run |
| Check data quality | Query `hdp_dev.ops.dq_results` or run `05_dq_monitoring` |
| Inspect rejected rows | Read the table's quarantine Delta path |

## 15. Validation numbers

| Check | Expected |
|---|---|
| `fact_encounter` rows | 65,946 |
| `fact_claim` rows | 117,775 |
| `fact_procedure` rows | 179,100 |
| `fact_condition` rows | 39,585 |
| `fact_observation` rows | 816,125 |
| Current patients (`dim_patient`, `mart_patient_360`) | 1,125 |
| Total encounter cost | 159,021,301.81 |
| `mart_top_conditions` rows | 252 |
| FHIR resources | 162,315 rows, 100 bundle files |

The same counts are checked in Synapse and in Power BI.

## 16. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `_e_provider_id` cannot be resolved in `asof_key` | The function used one column name for both the fact and the dimension | Use the `dim_bk` parameter (`dim_bk="provider_id"`) |
| `CANNOT_RESOLVE_DATAFRAME_COLUMN` in marts | `spark.table(...)` was called twice, creating two different DataFrames, and a join referenced the wrong one | Join on plain column names, or keep each DataFrame in one variable |
| `mart_provider_productivity` is missing procedures | A left join dropped provider and year groups with no encounters | Use a full outer join, grouped by provider and year |
| Window warning in `mart_top_conditions` | Rank without a partition | Harmless for 252 rows |
| `DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD` or `HISTORICAL_VERSIONS_EXIST` | The deletion-vector drop needs two runs 24 hours apart | Wait 24 hours, then run the drop again |
| 403 from Synapse `OPENROWSET` | Role assignment missing or still propagating | Check **Storage Blob Data Reader** for the workspace managed identity |

## 17. Known limitations and roadmap

**Limitations**
- Each fact follows a single silver table. A change to an encounter does not update existing claim, procedure, medication, condition or observation facts until a run with `full_refresh = true`.
- Claim financials come from the linked encounter, not separate charge and paid fields.
- There is no `condition_family` mapping yet. Diagnosis grouping uses the encounter reason description.

**Roadmap**
- Add a `dim_condition_family` and a family key on the condition and encounter facts.
- Finish the deletion-vector protocol drop on all gold tables and set the property on table creation in `gold_common.py`.
- Refresh dependent facts automatically when an encounter changes.
- Add Power BI refresh to the ADF pipeline with a service principal.
- Add CI checks (notebook linting, DQ rule tests) and environment promotion (dev to test to prod).

## License
Add a license file that matches your organization's policy.
