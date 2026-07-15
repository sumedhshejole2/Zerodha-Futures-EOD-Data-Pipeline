"""
Zerodha Futures EOD Medallion Pipeline
======================================

Architecture
------------
Source S3 -> Bronze S3 -> Glue Silver ETL -> Silver S3 -> Glue Gold ETL
-> Gold S3 -> Amazon Redshift -> Quant Research downstream DAG.

All orchestration is performed by Apache Airflow.

Business logic preserved from the existing pipeline:
- Prefer the previous trading day's source file and fall back to the latest file.
- Select the instrument file for the same date, with latest-file fallback.
- Filter NFO records whose symbol contains FUT.
- Enrich records with instrument name and expiry.
- Generate Ticker = name + YYMMM + FUT.
- Assign Contract Type from dense expiry rank.
- Deduplicate on Ticker + DateTime.
- Trigger the technical-score and ATR DAG after publishing succeeds.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from datetime import datetime, timedelta
from typing import Any, Dict, Optional, Tuple

import boto3
import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.redshift_data import RedshiftDataOperator
from airflow.utils.task_group import TaskGroup
from botocore.exceptions import ClientError

LOGGER = logging.getLogger(__name__)
IST = pendulum.timezone("Asia/Kolkata")


def _config(name: str, default: str = "") -> str:
    """Read an Airflow Variable first and then fall back to an environment value."""
    return Variable.get(name, default_var=os.getenv(name, default))


class Config:
    """Central configuration for the medallion pipeline."""

    AWS_CONN_ID = _config("ZERODHA_AWS_CONN_ID", "aws_default")
    AWS_REGION = _config("ZERODHA_AWS_REGION", "ap-south-1")

    SOURCE_BUCKET = _config("ZERODHA_SOURCE_BUCKET", "zerodha-dump")
    TARGET_BUCKET = _config("ZERODHA_TARGET_BUCKET", "alpha-eod-ieod-data")
    PLATFORM_PREFIX = _config("ZERODHA_PLATFORM_PREFIX", "zerodha-futures")

    GLUE_ROLE_ARN = _config("ZERODHA_GLUE_ROLE_ARN", "REPLACE_WITH_GLUE_ROLE_ARN")
    GLUE_SCRIPTS_PREFIX = _config(
        "ZERODHA_GLUE_SCRIPTS_PREFIX",
        f"{PLATFORM_PREFIX}/artifacts/glue-scripts",
    )
    GLUE_TEMP_PREFIX = _config(
        "ZERODHA_GLUE_TEMP_PREFIX",
        f"{PLATFORM_PREFIX}/artifacts/glue-temp",
    )

    BRONZE_DATABASE = _config("ZERODHA_BRONZE_DATABASE", "zerodha_futures_bronze")
    SILVER_DATABASE = _config("ZERODHA_SILVER_DATABASE", "zerodha_futures_silver")
    GOLD_DATABASE = _config("ZERODHA_GOLD_DATABASE", "zerodha_futures_gold")

    BRONZE_CRAWLER = _config(
        "ZERODHA_BRONZE_CRAWLER", "zerodha-futures-bronze-crawler"
    )
    SILVER_CRAWLER = _config(
        "ZERODHA_SILVER_CRAWLER", "zerodha-futures-silver-crawler"
    )
    GOLD_CRAWLER = _config(
        "ZERODHA_GOLD_CRAWLER", "zerodha-futures-gold-crawler"
    )

    BRONZE_TO_SILVER_JOB = _config(
        "ZERODHA_BRONZE_TO_SILVER_JOB", "zerodha-futures-bronze-to-silver"
    )
    SILVER_TO_GOLD_JOB = _config(
        "ZERODHA_SILVER_TO_GOLD_JOB", "zerodha-futures-silver-to-gold"
    )

    GLUE_VERSION = _config("ZERODHA_GLUE_VERSION", "5.0")
    GLUE_WORKER_TYPE = _config("ZERODHA_GLUE_WORKER_TYPE", "G.1X")
    GLUE_NUMBER_OF_WORKERS = int(_config("ZERODHA_GLUE_NUMBER_OF_WORKERS", "5"))

    REDSHIFT_DATABASE = _config("ZERODHA_REDSHIFT_DATABASE", "quant_research")
    REDSHIFT_WORKGROUP_NAME = _config(
        "ZERODHA_REDSHIFT_WORKGROUP_NAME", "quant-research-workgroup"
    )
    REDSHIFT_CLUSTER_IDENTIFIER = _config(
        "ZERODHA_REDSHIFT_CLUSTER_IDENTIFIER", ""
    )
    REDSHIFT_DB_USER = _config("ZERODHA_REDSHIFT_DB_USER", "")
    REDSHIFT_SECRET_ARN = _config(
        "ZERODHA_REDSHIFT_SECRET_ARN", "REPLACE_WITH_REDSHIFT_SECRET_ARN"
    )
    REDSHIFT_IAM_ROLE_ARN = _config(
        "ZERODHA_REDSHIFT_IAM_ROLE_ARN", "REPLACE_WITH_REDSHIFT_IAM_ROLE_ARN"
    )

    DOWNSTREAM_DAG_ID = _config(
        "ZERODHA_DOWNSTREAM_DAG_ID", "process_technical_scores_and_atr_optimized"
    )

    @classmethod
    def bronze_root(cls) -> str:
        return f"s3://{cls.TARGET_BUCKET}/{cls.PLATFORM_PREFIX}/bronze"

    @classmethod
    def silver_root(cls) -> str:
        return f"s3://{cls.TARGET_BUCKET}/{cls.PLATFORM_PREFIX}/silver"

    @classmethod
    def gold_root(cls) -> str:
        return f"s3://{cls.TARGET_BUCKET}/{cls.PLATFORM_PREFIX}/gold"

    @classmethod
    def glue_script_uri(cls, filename: str) -> str:
        return f"s3://{cls.TARGET_BUCKET}/{cls.GLUE_SCRIPTS_PREFIX}/{filename}"


# ---------------------------------------------------------------------------
# S3 helpers used by Airflow PythonOperator tasks
# ---------------------------------------------------------------------------


def _s3_client():
    """Create an S3 client using the Airflow worker's IAM role/connection chain."""
    return boto3.client("s3", region_name=Config.AWS_REGION)


def _redshift_data_client():
    return boto3.client("redshift-data", region_name=Config.AWS_REGION)


def _head_object_exists(client, bucket: str, key: str) -> bool:
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def _extract_date_from_filename(key: str) -> Optional[str]:
    filename = key.rsplit("/", 1)[-1]
    match = re.match(r"^(\d{4}-\d{2}-\d{2})_", filename)
    if not match:
        return None
    try:
        datetime.strptime(match.group(1), "%Y-%m-%d")
    except ValueError:
        return None
    return match.group(1)


def _find_latest_s3_file(
    client,
    bucket: str,
    suffix: str,
    prefix: str = "",
) -> Tuple[Optional[str], Optional[str]]:
    """Return the latest date-prefixed S3 key matching a suffix."""
    LOGGER.info(
        "Searching latest source file: bucket=%s prefix=%s suffix=%s",
        bucket,
        prefix,
        suffix,
    )
    paginator = client.get_paginator("list_objects_v2")
    candidates = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(suffix):
                continue
            date_value = _extract_date_from_filename(key)
            if date_value:
                candidates.append((date_value, key))

    if not candidates:
        return None, None

    candidates.sort(key=lambda item: item[0], reverse=True)
    latest_date, latest_key = candidates[0]
    LOGGER.info("Latest source file selected: s3://%s/%s", bucket, latest_key)
    return latest_key, latest_date


def _s3_uri(bucket: str, key: str) -> str:
    return f"s3://{bucket}/{key}"


def _split_s3_uri(uri: str) -> Tuple[str, str]:
    if not uri.startswith("s3://"):
        raise AirflowException(f"Invalid S3 URI: {uri}")
    path = uri[5:]
    bucket, _, key = path.partition("/")
    if not bucket or not key:
        raise AirflowException(f"Invalid S3 URI: {uri}")
    return bucket, key


def _write_json(client, bucket: str, key: str, payload: Dict[str, Any]) -> None:
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, default=str, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def _copy_object(
    client,
    source_bucket: str,
    source_key: str,
    target_bucket: str,
    target_key: str,
) -> Dict[str, Any]:
    source_head = client.head_object(Bucket=source_bucket, Key=source_key)
    LOGGER.info(
        "Copying source object s3://%s/%s to s3://%s/%s",
        source_bucket,
        source_key,
        target_bucket,
        target_key,
    )
    client.copy_object(
        Bucket=target_bucket,
        Key=target_key,
        CopySource={"Bucket": source_bucket, "Key": source_key},
        MetadataDirective="COPY",
    )
    target_head = client.head_object(Bucket=target_bucket, Key=target_key)

    if source_head["ContentLength"] != target_head["ContentLength"]:
        raise AirflowException(
            f"S3 copy size mismatch for {source_key}: "
            f"source={source_head['ContentLength']} target={target_head['ContentLength']}"
        )

    return {
        "content_length": source_head["ContentLength"],
        "etag": source_head.get("ETag", "").strip('"'),
        "last_modified": source_head.get("LastModified"),
    }


def _prefix_contains_parquet(uri: str) -> bool:
    bucket, prefix = _split_s3_uri(uri)
    client = _s3_client()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        if any(
            obj["Key"].endswith(".parquet") and obj.get("Size", 0) > 0
            for obj in page.get("Contents", [])
        ):
            return True
    return False


# ---------------------------------------------------------------------------
# PythonOperator callables
# ---------------------------------------------------------------------------


def resolve_processing_date(**context) -> Dict[str, str]:
    """Resolve a deterministic date using override_date or Airflow data interval."""
    override_date = context.get("params", {}).get("override_date")
    if override_date:
        try:
            processing_date = datetime.strptime(override_date, "%Y-%m-%d").date()
        except ValueError as exc:
            raise AirflowException(
                "override_date must use YYYY-MM-DD format"
            ) from exc
        source = "override_date"
    else:
        data_interval_end = context["data_interval_end"].in_timezone(IST)
        processing_date = data_interval_end.date() - timedelta(days=1)
        source = "data_interval_end_minus_one_day"

    result = {
        "processing_date": processing_date.strftime("%Y-%m-%d"),
        "date_source": source,
    }
    LOGGER.info("Resolved processing date: %s", result)
    return result


def ingest_zerodha_files_to_bronze(**context) -> Dict[str, Any]:
    """
    Select Zerodha source objects and copy them into immutable Bronze paths.

    The selection/fallback behavior intentionally preserves the current pipeline logic.
    """
    ti = context["ti"]
    run_id = context["run_id"]
    resolved = ti.xcom_pull(
        task_ids="initialization.resolve_processing_date", key="return_value"
    )
    preferred_date = resolved["processing_date"]
    client = _s3_client()

    preferred_data_key = f"{preferred_date}_data.parquet"
    fallback_used = False

    LOGGER.info(
        "Checking preferred Zerodha data object: s3://%s/%s",
        Config.SOURCE_BUCKET,
        preferred_data_key,
    )

    if _head_object_exists(client, Config.SOURCE_BUCKET, preferred_data_key):
        data_key = preferred_data_key
        actual_data_date = preferred_date
    else:
        LOGGER.warning(
            "Preferred data object is missing. Falling back to latest *_data.parquet."
        )
        fallback_used = True
        data_key, actual_data_date = _find_latest_s3_file(
            client=client,
            bucket=Config.SOURCE_BUCKET,
            suffix="_data.parquet",
        )
        if not data_key or not actual_data_date:
            raise AirflowException(
                f"No *_data.parquet object found in s3://{Config.SOURCE_BUCKET}/"
            )

    preferred_instrument_key = f"{actual_data_date}_kite_instruments.parquet"
    if _head_object_exists(client, Config.SOURCE_BUCKET, preferred_instrument_key):
        instrument_key = preferred_instrument_key
        instrument_date = actual_data_date
    else:
        LOGGER.warning(
            "Matching instrument object is missing for %s. Falling back to latest instrument file.",
            actual_data_date,
        )
        fallback_used = True
        instrument_key, instrument_date = _find_latest_s3_file(
            client=client,
            bucket=Config.SOURCE_BUCKET,
            suffix="_kite_instruments.parquet",
        )
        if not instrument_key or not instrument_date:
            raise AirflowException(
                f"No *_kite_instruments.parquet object found in s3://{Config.SOURCE_BUCKET}/"
            )

    if instrument_date != actual_data_date:
        LOGGER.warning(
            "Source date mismatch retained by design: data_date=%s instrument_date=%s",
            actual_data_date,
            instrument_date,
        )

    base_prefix = f"{Config.PLATFORM_PREFIX}/bronze"
    bronze_data_key = (
        f"{base_prefix}/market_data/trade_date={actual_data_date}/market_data.parquet"
    )
    bronze_instrument_key = (
        f"{base_prefix}/instruments/snapshot_date={instrument_date}/"
        "kite_instruments.parquet"
    )

    data_metadata = _copy_object(
        client,
        Config.SOURCE_BUCKET,
        data_key,
        Config.TARGET_BUCKET,
        bronze_data_key,
    )
    instrument_metadata = _copy_object(
        client,
        Config.SOURCE_BUCKET,
        instrument_key,
        Config.TARGET_BUCKET,
        bronze_instrument_key,
    )

    safe_run_id = re.sub(r"[^A-Za-z0-9_.=-]", "_", run_id)
    manifest_key = (
        f"{base_prefix}/source_manifests/trade_date={actual_data_date}/"
        f"manifest_{safe_run_id}.json"
    )
    audit_key = (
        f"{base_prefix}/ingestion_audit/run_date={pendulum.now(IST).date()}/"
        f"audit_{safe_run_id}.json"
    )

    payload: Dict[str, Any] = {
        "dag_id": context["dag"].dag_id,
        "run_id": run_id,
        "logical_date": str(context["logical_date"]),
        "preferred_trade_date": preferred_date,
        "actual_data_date": actual_data_date,
        "instrument_snapshot_date": instrument_date,
        "fallback_used": fallback_used,
        "source_bucket": Config.SOURCE_BUCKET,
        "source_data_key": data_key,
        "source_instrument_key": instrument_key,
        "bronze_data_uri": _s3_uri(Config.TARGET_BUCKET, bronze_data_key),
        "bronze_instrument_uri": _s3_uri(
            Config.TARGET_BUCKET, bronze_instrument_key
        ),
        "data_file_size": data_metadata["content_length"],
        "data_etag": data_metadata["etag"],
        "instrument_file_size": instrument_metadata["content_length"],
        "instrument_etag": instrument_metadata["etag"],
        "ingestion_timestamp": pendulum.now("UTC").to_iso8601_string(),
        "status": "BRONZE_COMPLETED",
    }
    _write_json(client, Config.TARGET_BUCKET, manifest_key, payload)
    _write_json(client, Config.TARGET_BUCKET, audit_key, payload)

    payload["manifest_uri"] = _s3_uri(Config.TARGET_BUCKET, manifest_key)
    payload["audit_uri"] = _s3_uri(Config.TARGET_BUCKET, audit_key)

    LOGGER.info("Bronze ingestion completed: %s", json.dumps(payload, default=str))
    return payload


def validate_s3_layer(prefix_template: str, layer_name: str, **context) -> None:
    """Fail the task when a required layer partition contains no Parquet output."""
    ti = context["ti"]
    ingestion = ti.xcom_pull(
        task_ids="bronze.ingest_zerodha_files_to_bronze", key="return_value"
    )
    actual_data_date = ingestion["actual_data_date"]
    prefix = prefix_template.format(
        bucket=Config.TARGET_BUCKET,
        platform_prefix=Config.PLATFORM_PREFIX,
        processing_date=actual_data_date,
    )
    LOGGER.info("Validating %s output at %s", layer_name, prefix)
    if not _prefix_contains_parquet(prefix):
        raise AirflowException(
            f"{layer_name} validation failed: no non-empty Parquet object under {prefix}"
        )
    LOGGER.info("%s validation succeeded for %s", layer_name, prefix)


def validate_configuration() -> None:
    """Validate deployment values before starting expensive Glue tasks."""
    invalid = []
    for name, value in {
        "ZERODHA_GLUE_ROLE_ARN": Config.GLUE_ROLE_ARN,
        "ZERODHA_REDSHIFT_SECRET_ARN": Config.REDSHIFT_SECRET_ARN,
        "ZERODHA_REDSHIFT_IAM_ROLE_ARN": Config.REDSHIFT_IAM_ROLE_ARN,
    }.items():
        if not value or value.startswith("REPLACE_WITH_"):
            invalid.append(name)

    if not Config.REDSHIFT_WORKGROUP_NAME and not Config.REDSHIFT_CLUSTER_IDENTIFIER:
        invalid.append(
            "ZERODHA_REDSHIFT_WORKGROUP_NAME or ZERODHA_REDSHIFT_CLUSTER_IDENTIFIER"
        )

    if invalid:
        raise AirflowException(
            "Missing deployment configuration: " + ", ".join(invalid)
        )
    LOGGER.info("Pipeline configuration validation succeeded")


def _execute_redshift_query(sql: str) -> Dict[str, Any]:
    """Execute a Redshift Data API query and return the first row as a dictionary."""
    client = _redshift_data_client()
    request: Dict[str, Any] = {
        "Database": Config.REDSHIFT_DATABASE,
        "Sql": sql,
        "SecretArn": Config.REDSHIFT_SECRET_ARN,
        "StatementName": "zerodha-futures-validation",
    }
    if Config.REDSHIFT_WORKGROUP_NAME:
        request["WorkgroupName"] = Config.REDSHIFT_WORKGROUP_NAME
    else:
        request["ClusterIdentifier"] = Config.REDSHIFT_CLUSTER_IDENTIFIER
        if Config.REDSHIFT_DB_USER:
            request["DbUser"] = Config.REDSHIFT_DB_USER

    response = client.execute_statement(**request)
    statement_id = response["Id"]
    LOGGER.info("Submitted Redshift validation statement: %s", statement_id)

    final_status: Dict[str, Any] = {}
    for _ in range(180):
        final_status = client.describe_statement(Id=statement_id)
        state = final_status["Status"]
        if state == "FINISHED":
            break
        if state in {"FAILED", "ABORTED"}:
            raise AirflowException(
                f"Redshift validation failed: {final_status.get('Error', state)}"
            )
        time.sleep(5)
    else:
        raise AirflowException(
            f"Timed out waiting for Redshift validation statement {statement_id}"
        )

    if not final_status.get("HasResultSet"):
        return {}

    result = client.get_statement_result(Id=statement_id)
    columns = [column["name"] for column in result.get("ColumnMetadata", [])]
    records = result.get("Records", [])
    if not records:
        return {}

    def field_value(field: Dict[str, Any]) -> Any:
        for key in ("longValue", "doubleValue", "stringValue", "booleanValue"):
            if key in field:
                return field[key]
        return None

    return {
        column: field_value(field)
        for column, field in zip(columns, records[0])
    }


def validate_redshift_load(**context) -> None:
    ti = context["ti"]
    ingestion = ti.xcom_pull(
        task_ids="bronze.ingest_zerodha_files_to_bronze", key="return_value"
    )
    trade_date = ingestion["actual_data_date"]
    sql = f"""
        SELECT
            COUNT(*) AS row_count,
            COUNT(*) - COUNT(DISTINCT ticker || '|' || market_datetime::VARCHAR)
                AS duplicate_rows
        FROM market_data.fact_futures_eod
        WHERE trade_date = DATE '{trade_date}';
    """
    result = _execute_redshift_query(sql)
    row_count = int(result.get("row_count") or 0)
    duplicate_rows = int(result.get("duplicate_rows") or 0)
    if row_count <= 0:
        raise AirflowException(
            f"Redshift validation failed: no rows for trade_date={trade_date}"
        )
    if duplicate_rows != 0:
        raise AirflowException(
            f"Redshift validation failed: {duplicate_rows} duplicate keys for {trade_date}"
        )
    LOGGER.info(
        "Redshift validation succeeded: trade_date=%s row_count=%s",
        trade_date,
        row_count,
    )


def write_success_audit(**context) -> None:
    ti = context["ti"]
    ingestion = ti.xcom_pull(
        task_ids="bronze.ingest_zerodha_files_to_bronze", key="return_value"
    )
    run_id = context["run_id"]
    safe_run_id = re.sub(r"[^A-Za-z0-9_.=-]", "_", run_id)
    key = (
        f"{Config.PLATFORM_PREFIX}/gold/publishing_audit/"
        f"trade_date={ingestion['actual_data_date']}/success_{safe_run_id}.json"
    )
    payload = {
        **ingestion,
        "pipeline_status": "SUCCESS",
        "completed_timestamp": pendulum.now("UTC").to_iso8601_string(),
        "redshift_database": Config.REDSHIFT_DATABASE,
        "downstream_dag_id": Config.DOWNSTREAM_DAG_ID,
    }
    _write_json(_s3_client(), Config.TARGET_BUCKET, key, payload)
    LOGGER.info("Success audit written to s3://%s/%s", Config.TARGET_BUCKET, key)


# ---------------------------------------------------------------------------
# Glue crawler definitions
# ---------------------------------------------------------------------------


def _crawler_config(
    name: str,
    database: str,
    table_prefix: str,
    paths: list[str],
) -> Dict[str, Any]:
    return {
        "Name": name,
        "Role": Config.GLUE_ROLE_ARN,
        "DatabaseName": database,
        "Targets": {"S3Targets": [{"Path": path} for path in paths]},
        "TablePrefix": table_prefix,
        "SchemaChangePolicy": {
            "UpdateBehavior": "UPDATE_IN_DATABASE",
            "DeleteBehavior": "LOG",
        },
        "RecrawlPolicy": {"RecrawlBehavior": "CRAWL_EVERYTHING"},
        "Configuration": json.dumps(
            {
                "Version": 1.0,
                "Grouping": {"TableGroupingPolicy": "CombineCompatibleSchemas"},
            }
        ),
    }


BRONZE_CRAWLER_CONFIG = _crawler_config(
    Config.BRONZE_CRAWLER,
    Config.BRONZE_DATABASE,
    "bronze_",
    [
        f"{Config.bronze_root()}/market_data/",
        f"{Config.bronze_root()}/instruments/",
        f"{Config.bronze_root()}/ingestion_audit/",
    ],
)

SILVER_CRAWLER_CONFIG = _crawler_config(
    Config.SILVER_CRAWLER,
    Config.SILVER_DATABASE,
    "silver_",
    [
        f"{Config.silver_root()}/futures_enriched/",
        f"{Config.silver_root()}/instrument_master/",
        f"{Config.silver_root()}/quarantine/",
        f"{Config.silver_root()}/data_quality/",
    ],
)

GOLD_CRAWLER_CONFIG = _crawler_config(
    Config.GOLD_CRAWLER,
    Config.GOLD_DATABASE,
    "gold_",
    [
        f"{Config.gold_root()}/futures_contract_history/",
        f"{Config.gold_root()}/futures_near_month/",
        f"{Config.gold_root()}/futures_next_month/",
        f"{Config.gold_root()}/futures_far_month/",
        f"{Config.gold_root()}/publishing_metrics/",
        f"{Config.gold_root()}/publishing_audit/",
    ],
)


# ---------------------------------------------------------------------------
# Redshift SQL
# ---------------------------------------------------------------------------

REDSHIFT_COPY_AND_MERGE_SQL = [
    "TRUNCATE TABLE market_data.stg_futures_eod;",
    f"""
    COPY market_data.stg_futures_eod
    FROM 's3://{Config.TARGET_BUCKET}/{Config.PLATFORM_PREFIX}/gold/redshift_exports/fact_futures_eod/trade_date={{{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")["actual_data_date"] }}}}/'
    IAM_ROLE '{Config.REDSHIFT_IAM_ROLE_ARN}'
    FORMAT AS PARQUET;
    """,
    """
    MERGE INTO market_data.fact_futures_eod AS target
    USING market_data.stg_futures_eod AS source
       ON target.ticker = source.ticker
      AND target.market_datetime = source.market_datetime
    WHEN MATCHED THEN UPDATE SET
        trade_date = source.trade_date,
        symbol = source.symbol,
        open_price = source.open_price,
        high_price = source.high_price,
        low_price = source.low_price,
        close_price = source.close_price,
        volume = source.volume,
        open_interest = source.open_interest,
        expiry_date = source.expiry_date,
        contract_type = source.contract_type,
        days_to_expiry = source.days_to_expiry,
        source_file = source.source_file,
        source_run_id = source.source_run_id,
        processed_timestamp = source.processed_timestamp
    WHEN NOT MATCHED THEN INSERT (
        market_datetime,
        trade_date,
        ticker,
        symbol,
        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        open_interest,
        expiry_date,
        contract_type,
        days_to_expiry,
        source_file,
        source_run_id,
        processed_timestamp
    ) VALUES (
        source.market_datetime,
        source.trade_date,
        source.ticker,
        source.symbol,
        source.open_price,
        source.high_price,
        source.low_price,
        source.close_price,
        source.volume,
        source.open_interest,
        source.expiry_date,
        source.contract_type,
        source.days_to_expiry,
        source.source_file,
        source.source_run_id,
        source.processed_timestamp
    );
    """,
]


def _redshift_operator_kwargs() -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {
        "database": Config.REDSHIFT_DATABASE,
        "secret_arn": Config.REDSHIFT_SECRET_ARN,
        "aws_conn_id": Config.AWS_CONN_ID,
        "region_name": Config.AWS_REGION,
        "wait_for_completion": True,
        "poll_interval": 10,
    }
    if Config.REDSHIFT_WORKGROUP_NAME:
        kwargs["workgroup_name"] = Config.REDSHIFT_WORKGROUP_NAME
    else:
        kwargs["cluster_identifier"] = Config.REDSHIFT_CLUSTER_IDENTIFIER
        if Config.REDSHIFT_DB_USER:
            kwargs["db_user"] = Config.REDSHIFT_DB_USER
    return kwargs


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="Zerodha_Futures_EOD_Medallion_Pipeline",
    description=(
        "Airflow-orchestrated Bronze/Silver/Gold Zerodha futures platform "
        "using S3, AWS Glue, Glue Data Catalog and Amazon Redshift"
    ),
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(2025, 10, 31, tz=IST),
    schedule="0 1 * * *",
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    params={"override_date": None},
    tags=[
        "zerodha",
        "futures",
        "medallion",
        "aws",
        "glue",
        "redshift",
        "quant-research",
    ],
) as dag:
    start = EmptyOperator(task_id="start")

    with TaskGroup(group_id="initialization") as initialization:
        validate_config = PythonOperator(
            task_id="validate_configuration",
            python_callable=validate_configuration,
        )
        resolve_date = PythonOperator(
            task_id="resolve_processing_date",
            python_callable=resolve_processing_date,
        )
        validate_config >> resolve_date

    with TaskGroup(group_id="bronze") as bronze:
        ingest_bronze = PythonOperator(
            task_id="ingest_zerodha_files_to_bronze",
            python_callable=ingest_zerodha_files_to_bronze,
        )

        validate_bronze = PythonOperator(
            task_id="validate_bronze_output",
            python_callable=validate_s3_layer,
            op_kwargs={
                "prefix_template": (
                    "s3://{bucket}/{platform_prefix}/bronze/market_data/"
                    "trade_date={processing_date}/"
                ),
                "layer_name": "Bronze",
            },
        )

        crawl_bronze = GlueCrawlerOperator(
            task_id="run_bronze_glue_crawler",
            config=BRONZE_CRAWLER_CONFIG,
            aws_conn_id=Config.AWS_CONN_ID,
            region_name=Config.AWS_REGION,
            wait_for_completion=True,
            poll_interval=10,
        )

        ingest_bronze >> validate_bronze >> crawl_bronze

    with TaskGroup(group_id="silver") as silver:
        bronze_to_silver = GlueJobOperator(
            task_id="run_bronze_to_silver_glue_job",
            job_name=Config.BRONZE_TO_SILVER_JOB,
            job_desc="Transform raw Zerodha futures into clean enriched Silver data",
            script_location=Config.glue_script_uri("bronze_to_silver.py"),
            iam_role_arn=Config.GLUE_ROLE_ARN,
            s3_bucket=Config.TARGET_BUCKET,
            script_args={
                "--PROCESSING_DATE": (
                    '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                    '["actual_data_date"] }}'
                ),
                "--INSTRUMENT_DATE": (
                    '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                    '["instrument_snapshot_date"] }}'
                ),
                "--RUN_ID": "{{ run_id }}",
                "--BRONZE_DATA_PATH": (
                    f"{Config.bronze_root()}/market_data/trade_date="
                    '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                    '["actual_data_date"] }}/'
                ),
                "--BRONZE_INSTRUMENT_PATH": (
                    f"{Config.bronze_root()}/instruments/snapshot_date="
                    '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                    '["instrument_snapshot_date"] }}/'
                ),
                "--SILVER_BASE_PATH": Config.silver_root(),
                "--SOURCE_DATA_FILE": (
                    '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                    '["source_data_key"] }}'
                ),
                "--enable-metrics": "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--job-language": "python",
            },
            create_job_kwargs={
                "GlueVersion": Config.GLUE_VERSION,
                "WorkerType": Config.GLUE_WORKER_TYPE,
                "NumberOfWorkers": Config.GLUE_NUMBER_OF_WORKERS,
                "ExecutionProperty": {"MaxConcurrentRuns": 1},
                "DefaultArguments": {
                    "--TempDir": (
                        f"s3://{Config.TARGET_BUCKET}/{Config.GLUE_TEMP_PREFIX}/"
                    ),
                    "--enable-spark-ui": "true",
                    "--spark-event-logs-path": (
                        f"s3://{Config.TARGET_BUCKET}/{Config.GLUE_TEMP_PREFIX}/spark-ui/"
                    ),
                },
            },
            update_config=True,
            wait_for_completion=True,
            verbose=True,
            stop_job_run_on_kill=True,
            sleep_before_return=10,
            aws_conn_id=Config.AWS_CONN_ID,
            region_name=Config.AWS_REGION,
        )

        validate_silver = PythonOperator(
            task_id="validate_silver_output",
            python_callable=validate_s3_layer,
            op_kwargs={
                "prefix_template": (
                    "s3://{bucket}/{platform_prefix}/silver/futures_enriched/"
                    "trade_date={processing_date}/"
                ),
                "layer_name": "Silver",
            },
        )

        crawl_silver = GlueCrawlerOperator(
            task_id="run_silver_glue_crawler",
            config=SILVER_CRAWLER_CONFIG,
            aws_conn_id=Config.AWS_CONN_ID,
            region_name=Config.AWS_REGION,
            wait_for_completion=True,
            poll_interval=10,
        )

        bronze_to_silver >> validate_silver >> crawl_silver

    with TaskGroup(group_id="gold") as gold:
        silver_to_gold = GlueJobOperator(
            task_id="run_silver_to_gold_glue_job",
            job_name=Config.SILVER_TO_GOLD_JOB,
            job_desc="Build Gold contract history and Redshift-ready futures datasets",
            script_location=Config.glue_script_uri("silver_to_gold.py"),
            iam_role_arn=Config.GLUE_ROLE_ARN,
            s3_bucket=Config.TARGET_BUCKET,
            script_args={
                "--PROCESSING_DATE": (
                    '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                    '["actual_data_date"] }}'
                ),
                "--RUN_ID": "{{ run_id }}",
                "--SILVER_INPUT_PATH": (
                    f"{Config.silver_root()}/futures_enriched/trade_date="
                    '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                    '["actual_data_date"] }}/'
                ),
                "--GOLD_BASE_PATH": Config.gold_root(),
                "--enable-metrics": "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--job-language": "python",
            },
            create_job_kwargs={
                "GlueVersion": Config.GLUE_VERSION,
                "WorkerType": Config.GLUE_WORKER_TYPE,
                "NumberOfWorkers": Config.GLUE_NUMBER_OF_WORKERS,
                "ExecutionProperty": {"MaxConcurrentRuns": 1},
                "DefaultArguments": {
                    "--TempDir": (
                        f"s3://{Config.TARGET_BUCKET}/{Config.GLUE_TEMP_PREFIX}/"
                    ),
                    "--enable-spark-ui": "true",
                    "--spark-event-logs-path": (
                        f"s3://{Config.TARGET_BUCKET}/{Config.GLUE_TEMP_PREFIX}/spark-ui/"
                    ),
                },
            },
            update_config=True,
            wait_for_completion=True,
            verbose=True,
            stop_job_run_on_kill=True,
            sleep_before_return=10,
            aws_conn_id=Config.AWS_CONN_ID,
            region_name=Config.AWS_REGION,
        )

        validate_gold = PythonOperator(
            task_id="validate_gold_output",
            python_callable=validate_s3_layer,
            op_kwargs={
                "prefix_template": (
                    "s3://{bucket}/{platform_prefix}/gold/redshift_exports/"
                    "fact_futures_eod/trade_date={processing_date}/"
                ),
                "layer_name": "Gold",
            },
        )

        crawl_gold = GlueCrawlerOperator(
            task_id="run_gold_glue_crawler",
            config=GOLD_CRAWLER_CONFIG,
            aws_conn_id=Config.AWS_CONN_ID,
            region_name=Config.AWS_REGION,
            wait_for_completion=True,
            poll_interval=10,
        )

        silver_to_gold >> validate_gold >> crawl_gold

    with TaskGroup(group_id="redshift") as redshift:
        copy_and_merge = RedshiftDataOperator(
            task_id="copy_and_merge_futures_eod",
            sql=REDSHIFT_COPY_AND_MERGE_SQL,
            statement_name="zerodha-futures-copy-and-merge",
            **_redshift_operator_kwargs(),
        )

        validate_redshift = PythonOperator(
            task_id="validate_redshift_load",
            python_callable=validate_redshift_load,
        )

        copy_and_merge >> validate_redshift

    trigger_technical_scores = TriggerDagRunOperator(
        task_id="trigger_technical_scores_and_atr",
        trigger_dag_id=Config.DOWNSTREAM_DAG_ID,
        wait_for_completion=True,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        poke_interval=30,
        conf={
            "source": "Zerodha_Futures_EOD_Medallion_Pipeline",
            "processing_date": (
                '{{ ti.xcom_pull(task_ids="bronze.ingest_zerodha_files_to_bronze")'
                '["actual_data_date"] }}'
            ),
            "gold_path": Config.gold_root(),
        },
    )

    success_audit = PythonOperator(
        task_id="write_success_audit",
        python_callable=write_success_audit,
    )
    end = EmptyOperator(task_id="end")

    (
        start
        >> initialization
        >> bronze
        >> silver
        >> gold
        >> redshift
        >> trigger_technical_scores
        >> success_audit
        >> end
    )
