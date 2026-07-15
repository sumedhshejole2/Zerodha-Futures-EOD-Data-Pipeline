# Zerodha Futures EOD Medallion Platform

## 1. What this package contains

This package is a complete replacement architecture for the current monolithic
Airflow/Pandas DAG. The original file is not modified.

| File | Purpose |
|---|---|
| `dags/zerodha_futures_medallion_pipeline.py` | Full Airflow orchestration DAG |
| `glue_jobs/bronze_to_silver.py` | AWS Glue PySpark transformation into Silver |
| `glue_jobs/silver_to_gold.py` | AWS Glue PySpark publishing into Gold |
| `sql/redshift/001_create_objects.sql` | Redshift schemas, tables and views |
| `sql/redshift/002_manual_copy_merge_template.sql` | Manual COPY/MERGE reference |
| `deploy/create_glue_databases.py` | One-time Glue database creation |
| `deploy/upload_glue_scripts.py` | Upload Glue scripts to S3 |
| `config/airflow_variables.example.json` | Required Airflow Variables |
| `iam/*.json` | Baseline IAM policy examples |
| `tests/test_static_contract.py` | Static business-logic checks |
| `quant_app/` | Redshift-backed Streamlit Quant Research application |

## 2. Business logic retained

The code preserves the existing pipeline behavior:

1. Prefer `{processing_date}_data.parquet`.
2. Fall back to the latest `*_data.parquet` when missing.
3. Prefer the instrument file matching the selected data date.
4. Fall back to the latest `*_kite_instruments.parquet` when missing.
5. Filter `exchange = NFO` and symbols containing `FUT`.
6. Join market records with instrument metadata by symbol.
7. Build `Ticker = name + YYMMM + FUT`.
8. Dense-rank contracts by expiry within `DateTime + Symbol`.
9. Assign Roman-numeral contract types for ranks 1 through 10.
10. Deduplicate on `Ticker + DateTime`.
11. Trigger `process_technical_scores_and_atr_optimized` after publishing.

## 3. Architecture

```text
zerodha-dump
    |
    | Airflow PythonOperator
    v
S3 Bronze (raw and date-partitioned)
    |
    | Airflow GlueCrawlerOperator
    v
Glue Data Catalog - Bronze
    |
    | Airflow GlueJobOperator / PySpark
    v
S3 Silver (clean, enriched, quarantined)
    |
    | Airflow GlueCrawlerOperator
    v
Glue Data Catalog - Silver
    |
    | Airflow GlueJobOperator / PySpark
    v
S3 Gold (history, contract-month and Redshift exports)
    |
    | Airflow GlueCrawlerOperator
    v
Glue Data Catalog - Gold
    |
    | Airflow RedshiftDataOperator: COPY + MERGE
    v
Amazon Redshift
    |
    | Airflow TriggerDagRunOperator
    v
Technical scores / ATR / Quant Research Application
```

## 4. S3 layout

```text
s3://alpha-eod-ieod-data/zerodha-futures/
├── artifacts/
│   ├── glue-scripts/
│   └── glue-temp/
├── bronze/
│   ├── market_data/trade_date=YYYY-MM-DD/
│   ├── instruments/snapshot_date=YYYY-MM-DD/
│   ├── ingestion_audit/run_date=YYYY-MM-DD/
│   └── source_manifests/trade_date=YYYY-MM-DD/
├── silver/
│   ├── futures_enriched/trade_date=YYYY-MM-DD/
│   ├── instrument_master/snapshot_date=YYYY-MM-DD/
│   ├── quarantine/trade_date=YYYY-MM-DD/
│   └── data_quality/processing_date=YYYY-MM-DD/
└── gold/
    ├── futures_contract_history/Symbol=.../trade_date=YYYY-MM-DD/
    ├── futures_near_month/trade_date=YYYY-MM-DD/
    ├── futures_next_month/trade_date=YYYY-MM-DD/
    ├── futures_far_month/trade_date=YYYY-MM-DD/
    ├── redshift_exports/fact_futures_eod/trade_date=YYYY-MM-DD/
    ├── publishing_metrics/trade_date=YYYY-MM-DD/
    └── publishing_audit/trade_date=YYYY-MM-DD/
```

## 5. Deployment sequence

### Step 1: Create IAM roles

Create:

- Airflow execution role with the permissions in
  `iam/airflow_execution_policy.json`.
- AWS Glue service role with the permissions in
  `iam/glue_service_policy.json` and the AWS managed Glue service-role policy.
- Redshift S3 role with read access to the Gold Redshift-export prefix.
- A Secrets Manager secret that Redshift Data API can use.

Replace bucket names and account-specific ARNs before applying the example policies.

### Step 2: Create Glue Data Catalog databases

From the project root, run:

```bash
python deploy/create_glue_databases.py
```

### Step 3: Upload the Glue scripts

```bash
python deploy/upload_glue_scripts.py
```

This uploads:

```text
s3://alpha-eod-ieod-data/zerodha-futures/artifacts/glue-scripts/bronze_to_silver.py
s3://alpha-eod-ieod-data/zerodha-futures/artifacts/glue-scripts/silver_to_gold.py
```

### Step 4: Create Redshift objects

Run `sql/redshift/001_create_objects.sql` in the target Redshift database.

### Step 5: Import Airflow Variables

Replace all placeholders in `config/airflow_variables.example.json`, then import:

```bash
airflow variables import config/airflow_variables.example.json
```

### Step 6: Install the Airflow Amazon provider

Install the package from `config/requirements-airflow.txt` in the Airflow environment.

### Step 7: Deploy the DAG

Copy:

```text
dags/zerodha_futures_medallion_pipeline.py
```

to the Airflow DAG folder.

## 6. Airflow date behavior

Default processing date:

```text
Airflow data_interval_end in Asia/Kolkata - 1 calendar day
```

Manual backfill:

```json
{
  "override_date": "2026-07-14"
}
```

The date is deterministic and does not use `date.today()`.

## 7. Airflow task flow

```text
start
  -> initialization.validate_configuration
  -> initialization.resolve_processing_date
  -> bronze.ingest_zerodha_files_to_bronze
  -> bronze.validate_bronze_output
  -> bronze.run_bronze_glue_crawler
  -> silver.run_bronze_to_silver_glue_job
  -> silver.validate_silver_output
  -> silver.run_silver_glue_crawler
  -> gold.run_silver_to_gold_glue_job
  -> gold.validate_gold_output
  -> gold.run_gold_glue_crawler
  -> redshift.copy_and_merge_futures_eod
  -> redshift.validate_redshift_load
  -> trigger_technical_scores_and_atr
  -> write_success_audit
  -> end
```

## 8. Silver output schema

| Column | Type |
|---|---|
| `DateTime` | timestamp |
| `Ticker` | string |
| `Symbol` | string |
| `Open` | double |
| `High` | double |
| `Low` | double |
| `Close` | double |
| `Volume` | long |
| `Open Interest` | long |
| `Expiry Date` | date |
| `Contract Type` | string |
| `trade_date` | date |
| `source_file` | string |
| `source_run_id` | string |
| `processed_timestamp` | timestamp |

## 9. Redshift uniqueness

The business uniqueness key is unchanged:

```text
Ticker + DateTime
```

Redshift uses:

```text
ticker + market_datetime
```

The staging table is truncated on every run. Gold Parquet is copied into staging,
then merged into the final table.

## 10. Important production notes

- Enable S3 versioning for the Bronze prefix.
- Replace all placeholder ARNs before unpausing the DAG.
- The crawler names, Glue jobs and Redshift objects are created/updated by the
  provided code, but IAM roles, Redshift and Secrets Manager must exist first.
- The current downstream technical-score DAG is retained. Update it to read Gold
  or Redshift when ready.
- Gold storage is partitioned instead of rewriting one full Parquet file per
  symbol. This is the scalable medallion equivalent of the current symbol-wise
  historical files.


## 11. Quant Research application

The `quant_app` folder contains a working Redshift Data API application. Configure
the environment values listed in `quant_app/README.md`, install its requirements,
and run `streamlit run app.py` from that folder.
