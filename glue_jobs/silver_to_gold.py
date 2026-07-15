"""
AWS Glue PySpark job: Silver -> Gold

The job creates scalable, partitioned replacements for the current symbol-wise
historical files while retaining the same logical uniqueness key:
Ticker + DateTime.

Outputs:
- Gold futures contract history partitioned by Symbol and trade_date.
- Near-month, next-month and far-month datasets.
- A Redshift-ready Parquet export with stable snake_case columns.
- Publishing metrics.
"""

from __future__ import annotations

import json
import logging
import sys
from typing import Dict

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

LOGGER = logging.getLogger(__name__)
LOGGER.setLevel(logging.INFO)

ARGS = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "PROCESSING_DATE",
        "RUN_ID",
        "SILVER_INPUT_PATH",
        "GOLD_BASE_PATH",
    ],
)

SC = SparkContext.getOrCreate()
GLUE_CONTEXT = GlueContext(SC)
SPARK = GLUE_CONTEXT.spark_session
JOB = Job(GLUE_CONTEXT)
JOB.init(ARGS["JOB_NAME"], ARGS)

SPARK.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
SPARK.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
SPARK.conf.set("spark.sql.parquet.compression.codec", "snappy")


def log(message: str, **fields) -> None:
    LOGGER.info(json.dumps({"message": message, **fields}, default=str, sort_keys=True))


def require_columns(df: DataFrame, required: list[str]) -> None:
    missing = [column for column in required if column not in df.columns]
    if missing:
        raise ValueError(f"Silver input is missing required columns: {missing}")


def write_metrics(metrics: Dict[str, int], output_path: str) -> None:
    frames = []
    for name, value in metrics.items():
        frames.append(
            SPARK.range(1).select(
                F.lit(name).alias("metric_name"),
                F.lit(int(value)).cast("long").alias("metric_value"),
                F.to_date(F.lit(ARGS["PROCESSING_DATE"])).alias("trade_date"),
                F.lit(ARGS["RUN_ID"]).alias("source_run_id"),
                F.current_timestamp().alias("recorded_timestamp"),
            )
        )
    metrics_df = frames[0]
    for metric_frame in frames[1:]:
        metrics_df = metrics_df.unionByName(metric_frame)
    (
        metrics_df.write.mode("overwrite")
        .partitionBy("trade_date")
        .parquet(output_path)
    )


def main() -> None:
    log(
        "Starting Silver to Gold job",
        processing_date=ARGS["PROCESSING_DATE"],
        silver_input_path=ARGS["SILVER_INPUT_PATH"],
    )

    silver_base_path = ARGS["SILVER_INPUT_PATH"].split("/trade_date=", 1)[0]
    silver = (
        SPARK.read.option("basePath", silver_base_path)
        .parquet(ARGS["SILVER_INPUT_PATH"])
    )
    required = [
        "DateTime",
        "Ticker",
        "Symbol",
        "Open",
        "High",
        "Low",
        "Close",
        "Volume",
        "Open Interest",
        "Expiry Date",
        "Contract Type",
        "trade_date",
        "source_file",
        "source_run_id",
        "processed_timestamp",
    ]
    require_columns(silver, required)

    silver_count = silver.count()
    if silver_count == 0:
        raise ValueError("Silver input is empty")

    # Preserve the original logical deduplication key and retain the latest record.
    dedupe_window = Window.partitionBy("Ticker", "DateTime").orderBy(
        F.col("processed_timestamp").desc()
    )
    history = (
        silver.withColumn("_row_number", F.row_number().over(dedupe_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
        .withColumn(
            "days_to_expiry",
            F.datediff(F.col("Expiry Date"), F.col("trade_date")),
        )
    )

    history_count = history.count()
    duplicate_count = silver_count - history_count

    gold_base = ARGS["GOLD_BASE_PATH"].rstrip("/")
    history_path = f"{gold_base}/futures_contract_history"
    near_path = f"{gold_base}/futures_near_month"
    next_path = f"{gold_base}/futures_next_month"
    far_path = f"{gold_base}/futures_far_month"
    redshift_path = f"{gold_base}/redshift_exports/fact_futures_eod"
    metrics_path = f"{gold_base}/publishing_metrics"

    # Symbol + trade_date partitioning replaces full symbol-file rewrites and scales
    # without changing the current business-level history semantics.
    (
        history.repartition("Symbol", "trade_date")
        .write.mode("overwrite")
        .partitionBy("Symbol", "trade_date")
        .parquet(history_path)
    )

    near_month = history.filter(F.col("Contract Type") == "I")
    next_month = history.filter(F.col("Contract Type") == "II")
    far_month = history.filter(F.col("Contract Type") == "III")

    (
        near_month.repartition("trade_date")
        .write.mode("overwrite")
        .partitionBy("trade_date")
        .parquet(near_path)
    )
    (
        next_month.repartition("trade_date")
        .write.mode("overwrite")
        .partitionBy("trade_date")
        .parquet(next_path)
    )
    (
        far_month.repartition("trade_date")
        .write.mode("overwrite")
        .partitionBy("trade_date")
        .parquet(far_path)
    )

    redshift_export = history.select(
        F.col("DateTime").cast("timestamp").alias("market_datetime"),
        F.col("trade_date").cast("date").alias("trade_date"),
        F.col("Ticker").cast("string").alias("ticker"),
        F.col("Symbol").cast("string").alias("symbol"),
        F.col("Open").cast("double").alias("open_price"),
        F.col("High").cast("double").alias("high_price"),
        F.col("Low").cast("double").alias("low_price"),
        F.col("Close").cast("double").alias("close_price"),
        F.col("Volume").cast("long").alias("volume"),
        F.col("Open Interest").cast("long").alias("open_interest"),
        F.col("Expiry Date").cast("date").alias("expiry_date"),
        F.col("Contract Type").cast("string").alias("contract_type"),
        F.col("days_to_expiry").cast("int").alias("days_to_expiry"),
        F.col("source_file").cast("string").alias("source_file"),
        F.col("source_run_id").cast("string").alias("source_run_id"),
        F.col("processed_timestamp").cast("timestamp").alias(
            "processed_timestamp"
        ),
    )

    redshift_partition_path = (
        f"{redshift_path}/trade_date={ARGS['PROCESSING_DATE']}"
    )
    (
        redshift_export.write.mode("overwrite")
        .parquet(redshift_partition_path)
    )

    metrics = {
        "silver_input_rows": silver_count,
        "gold_history_rows": history_count,
        "duplicate_rows_removed": duplicate_count,
        "near_month_rows": near_month.count(),
        "next_month_rows": next_month.count(),
        "far_month_rows": far_month.count(),
        "unique_symbols": history.select("Symbol").distinct().count(),
    }
    write_metrics(metrics, metrics_path)

    log(
        "Silver to Gold job completed",
        history_path=history_path,
        redshift_path=redshift_path,
        **metrics,
    )


try:
    main()
    JOB.commit()
except Exception:
    LOGGER.exception("Silver to Gold job failed")
    raise
