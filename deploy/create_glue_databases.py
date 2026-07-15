"""Create the Bronze, Silver and Gold AWS Glue databases.

The Airflow GlueCrawlerOperator creates/updates and runs the crawlers. This script
only ensures the catalog databases exist before the first DAG run.
"""

from __future__ import annotations

import logging
import os

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
LOGGER = logging.getLogger(__name__)

AWS_REGION = os.getenv("ZERODHA_AWS_REGION", "ap-south-1")
DATABASES = [
    os.getenv("ZERODHA_BRONZE_DATABASE", "zerodha_futures_bronze"),
    os.getenv("ZERODHA_SILVER_DATABASE", "zerodha_futures_silver"),
    os.getenv("ZERODHA_GOLD_DATABASE", "zerodha_futures_gold"),
]


def main() -> None:
    glue = boto3.client("glue", region_name=AWS_REGION)
    for database in DATABASES:
        try:
            glue.create_database(
                DatabaseInput={
                    "Name": database,
                    "Description": "Zerodha futures medallion data catalog database",
                }
            )
            LOGGER.info("Created Glue database: %s", database)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "AlreadyExistsException":
                LOGGER.info("Glue database already exists: %s", database)
            else:
                raise


if __name__ == "__main__":
    main()
