"""Amazon Redshift Data API access layer for the Quant Research application."""

from __future__ import annotations

import os
import time
from typing import Any, Dict, Iterable, List, Optional

import boto3
import pandas as pd

AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")
REDSHIFT_DATABASE = os.getenv("REDSHIFT_DATABASE", "quant_research")
REDSHIFT_WORKGROUP_NAME = os.getenv(
    "REDSHIFT_WORKGROUP_NAME", "quant-research-workgroup"
)
REDSHIFT_CLUSTER_IDENTIFIER = os.getenv("REDSHIFT_CLUSTER_IDENTIFIER", "")
REDSHIFT_DB_USER = os.getenv("REDSHIFT_DB_USER", "")
REDSHIFT_SECRET_ARN = os.getenv("REDSHIFT_SECRET_ARN", "")


def _client():
    return boto3.client("redshift-data", region_name=AWS_REGION)


def _field_value(field: Dict[str, Any]) -> Any:
    if field.get("isNull"):
        return None
    for key in (
        "stringValue",
        "longValue",
        "doubleValue",
        "booleanValue",
        "blobValue",
    ):
        if key in field:
            return field[key]
    return None


def execute_query(
    sql: str,
    parameters: Optional[List[Dict[str, str]]] = None,
    timeout_seconds: int = 180,
) -> pd.DataFrame:
    """Execute a parameterized SELECT through Redshift Data API."""
    if not REDSHIFT_SECRET_ARN:
        raise RuntimeError("REDSHIFT_SECRET_ARN is not configured")
    if not REDSHIFT_WORKGROUP_NAME and not REDSHIFT_CLUSTER_IDENTIFIER:
        raise RuntimeError(
            "Set REDSHIFT_WORKGROUP_NAME or REDSHIFT_CLUSTER_IDENTIFIER"
        )

    client = _client()
    request: Dict[str, Any] = {
        "Database": REDSHIFT_DATABASE,
        "SecretArn": REDSHIFT_SECRET_ARN,
        "Sql": sql,
        "StatementName": "quant-research-application-query",
    }
    if parameters:
        request["Parameters"] = parameters
    if REDSHIFT_WORKGROUP_NAME:
        request["WorkgroupName"] = REDSHIFT_WORKGROUP_NAME
    else:
        request["ClusterIdentifier"] = REDSHIFT_CLUSTER_IDENTIFIER
        if REDSHIFT_DB_USER:
            request["DbUser"] = REDSHIFT_DB_USER

    statement_id = client.execute_statement(**request)["Id"]
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        status = client.describe_statement(Id=statement_id)
        if status["Status"] == "FINISHED":
            break
        if status["Status"] in {"FAILED", "ABORTED"}:
            raise RuntimeError(status.get("Error", status["Status"]))
        time.sleep(1)
    else:
        client.cancel_statement(Id=statement_id)
        raise TimeoutError(f"Query timed out: {statement_id}")

    result = client.get_statement_result(Id=statement_id)
    columns = [item["name"] for item in result.get("ColumnMetadata", [])]
    rows = [
        [_field_value(field) for field in record]
        for record in result.get("Records", [])
    ]

    while result.get("NextToken"):
        result = client.get_statement_result(
            Id=statement_id,
            NextToken=result["NextToken"],
        )
        rows.extend(
            [_field_value(field) for field in record]
            for record in result.get("Records", [])
        )

    return pd.DataFrame(rows, columns=columns)


def list_symbols() -> list[str]:
    frame = execute_query(
        """
        SELECT DISTINCT symbol
        FROM market_data.fact_futures_eod
        WHERE symbol IS NOT NULL
        ORDER BY symbol;
        """
    )
    return frame["symbol"].astype(str).tolist() if not frame.empty else []


def load_futures_history(
    symbol: str,
    start_date: str,
    end_date: str,
    contract_type: str,
) -> pd.DataFrame:
    return execute_query(
        """
        SELECT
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
            days_to_expiry
        FROM market_data.fact_futures_eod
        WHERE symbol = :symbol
          AND trade_date BETWEEN :start_date AND :end_date
          AND (:contract_type = 'ALL' OR contract_type = :contract_type)
        ORDER BY market_datetime, expiry_date;
        """,
        parameters=[
            {"name": "symbol", "value": symbol},
            {"name": "start_date", "value": start_date},
            {"name": "end_date", "value": end_date},
            {"name": "contract_type", "value": contract_type},
        ],
    )
