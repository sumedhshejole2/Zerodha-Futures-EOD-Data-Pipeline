"""Upload Glue scripts to the configured S3 artifact location.

Run without command-line arguments. Configure through environment variables or edit
only the constants below before first deployment.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import boto3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
LOGGER = logging.getLogger(__name__)

AWS_REGION = os.getenv("ZERODHA_AWS_REGION", "ap-south-1")
TARGET_BUCKET = os.getenv("ZERODHA_TARGET_BUCKET", "alpha-eod-ieod-data")
PLATFORM_PREFIX = os.getenv("ZERODHA_PLATFORM_PREFIX", "zerodha-futures")
GLUE_SCRIPTS_PREFIX = os.getenv(
    "ZERODHA_GLUE_SCRIPTS_PREFIX",
    f"{PLATFORM_PREFIX}/artifacts/glue-scripts",
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = [
    PROJECT_ROOT / "glue_jobs" / "bronze_to_silver.py",
    PROJECT_ROOT / "glue_jobs" / "silver_to_gold.py",
]


def main() -> None:
    s3 = boto3.client("s3", region_name=AWS_REGION)
    for script in SCRIPTS:
        if not script.exists():
            raise FileNotFoundError(script)
        key = f"{GLUE_SCRIPTS_PREFIX}/{script.name}"
        LOGGER.info("Uploading %s to s3://%s/%s", script, TARGET_BUCKET, key)
        s3.upload_file(str(script), TARGET_BUCKET, key)
    LOGGER.info("All Glue scripts uploaded successfully")


if __name__ == "__main__":
    main()
