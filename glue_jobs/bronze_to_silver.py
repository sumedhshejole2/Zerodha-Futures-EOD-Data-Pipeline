"""
AWS Glue PySpark job: Bronze -> Silver

Preserved business logic:
- Filter exchange == NFO and symbols containing FUT.
- Join market data to instrument data by symbol.
- Add instrument name and expiry.
- Build Ticker = name + YYMMM + FUT.
- Dense-rank contracts by expiry for each DateTime + Symbol.
- Map ranks 1-10 to Roman numerals; retain numeric text above 10.
- Keep final columns and data types from the current pipeline.
- Deduplicate by Ticker + DateTime, retaining the latest processed row.

Additional medallion controls:
- Invalid/unmatched rows are written to quarantine rather than silently lost.
- Data-quality metrics are written to the Silver data_quality prefix.
- Output is partitioned by trade_date.
"""

from __future__ import annotations

import json
import logging
import sys
from typing import Dict, Iterable

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

LOGGER = logging.getLogger(__name__)
LOGGER.setLevel(logging.INFO)

REQUIRED_ARGS = [
    "JOB_NAME",
    "PROCESSING_DATE",
    "INSTRUMENT_DATE",
    "RUN_ID",
    "BRONZE_DATA_PATH",
    "BRONZE_INSTRUMENT_PATH",
    "SILVER_BASE_PATH",
    "SOURCE_DATA_FILE",
]

ARGS = getResolvedOptions(sys.argv, REQUIRED_ARGS)

SC = SparkContext.getOrCreate()
GLUE_CONTEXT = GlueContext(SC)
SPARK = GLUE_CONTEXT.spark_session
JOB = Job(GLUE_CONTEXT)
JOB.init(ARGS["JOB_NAME"], ARGS)

SPARK.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
SPARK.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
SPARK.conf.set("spark.sql.parquet.compression.codec", "snappy")


def log(message: str, **fields) -> None:
    payload = {"message": message, **fields}
    LOGGER.info(json.dumps(payload, default=str, sort_keys=True))


def normalize_columns(df: DataFrame) -> DataFrame:
    """Trim source column names while keeping their original casing."""
    for column in df.columns:
        clean = column.strip()
        if clean != column:
            df = df.withColumnRenamed(column, clean)
    return df


def column_lookup(df: DataFrame) -> Dict[str, str]:
    return {column.strip().lower(): column for column in df.columns}


def require_columns(df: DataFrame, required: Iterable[str], dataset: str) -> Dict[str, str]:
    lookup = column_lookup(df)
    missing = [name for name in required if name.lower() not in lookup]
    if missing:
        raise ValueError(f"{dataset} is missing required columns: {missing}")
    return lookup


def rename_market_columns(df: DataFrame) -> DataFrame:
    lookup = require_columns(
        df,
        ["exchange", "symbol", "date", "open", "high", "low", "close", "volume", "oi"],
        "Bronze market data",
    )
    mapping = {
        lookup["exchange"]: "exchange",
        lookup["symbol"]: "symbol",
        lookup["date"]: "source_date",
        lookup["open"]: "source_open",
        lookup["high"]: "source_high",
        lookup["low"]: "source_low",
        lookup["close"]: "source_close",
        lookup["volume"]: "source_volume",
        lookup["oi"]: "source_oi",
    }
    for old, new in mapping.items():
        if old != new:
            df = df.withColumnRenamed(old, new)
    return df


def rename_instrument_columns(df: DataFrame) -> DataFrame:
    lookup = require_columns(df, ["Symbol", "name", "expiry"], "Bronze instrument data")
    mapping = {
        lookup["symbol"]: "instrument_symbol",
        lookup["name"]: "instrument_name",
        lookup["expiry"]: "instrument_expiry",
    }
    for old, new in mapping.items():
        if old != new:
            df = df.withColumnRenamed(old, new)
    return df


def count_metrics(**frames: DataFrame) -> Dict[str, int]:
    return {name: frame.count() for name, frame in frames.items()}


def write_quality_metrics(record: Dict[str, object], output_path: str) -> None:
    metric_frames = []
    for name, value in record.items():
        metric_frames.append(
            SPARK.range(1).select(
                F.lit(str(name)).alias("metric_name"),
                F.lit(int(value)).cast("long").alias("metric_value"),
                F.to_date(F.lit(ARGS["PROCESSING_DATE"])).alias("processing_date"),
                F.lit(ARGS["RUN_ID"]).alias("run_id"),
                F.current_timestamp().alias("recorded_timestamp"),
            )
        )

    metrics_df = metric_frames[0]
    for metric_frame in metric_frames[1:]:
        metrics_df = metrics_df.unionByName(metric_frame)

    (
        metrics_df.write.mode("overwrite")
        .partitionBy("processing_date")
        .parquet(output_path)
    )


def main() -> None:
    log(
        "Starting Bronze to Silver job",
        processing_date=ARGS["PROCESSING_DATE"],
        bronze_data_path=ARGS["BRONZE_DATA_PATH"],
        bronze_instrument_path=ARGS["BRONZE_INSTRUMENT_PATH"],
    )

    market_raw = normalize_columns(SPARK.read.parquet(ARGS["BRONZE_DATA_PATH"]))
    instrument_raw = normalize_columns(
        SPARK.read.parquet(ARGS["BRONZE_INSTRUMENT_PATH"])
    )

    market = rename_market_columns(market_raw)
    instruments = rename_instrument_columns(instrument_raw)

    raw_market_count = market.count()
    raw_instrument_count = instruments.count()
    if raw_market_count == 0:
        raise ValueError("Bronze market dataset is empty")
    if raw_instrument_count == 0:
        raise ValueError("Bronze instrument dataset is empty")

    futures = market.filter(
        (F.upper(F.col("exchange")) == F.lit("NFO"))
        & F.upper(F.col("symbol")).contains("FUT")
    )
    futures_count = futures.count()
    if futures_count == 0:
        raise ValueError("No NFO futures records found in Bronze market data")

    # Keep only the instrument fields required by the original transformation.
    instruments_selected = instruments.select(
        F.col("instrument_symbol").cast("string").alias("join_symbol"),
        F.col("instrument_name").cast("string").alias("instrument_name"),
        F.to_date(F.col("instrument_expiry")).alias("instrument_expiry"),
    ).dropDuplicates(["join_symbol", "instrument_name", "instrument_expiry"])

    joined = futures.alias("market").join(
        instruments_selected.alias("instrument"),
        F.col("market.symbol") == F.col("instrument.join_symbol"),
        "left",
    )

    common = (
        joined.withColumn("DateTime", F.to_timestamp(F.col("source_date")))
        .withColumn("Symbol", F.col("instrument_name").cast("string"))
        .withColumn("Expiry Date", F.col("instrument_expiry").cast("date"))
        .withColumn("Open", F.col("source_open").cast("double"))
        .withColumn("High", F.col("source_high").cast("double"))
        .withColumn("Low", F.col("source_low").cast("double"))
        .withColumn("Close", F.col("source_close").cast("double"))
        .withColumn("Volume", F.col("source_volume").cast("long"))
        .withColumn("Open Interest", F.col("source_oi").cast("long"))
        .withColumn("trade_date", F.to_date(F.col("DateTime")))
        .withColumn("source_file", F.lit(ARGS["SOURCE_DATA_FILE"]))
        .withColumn("source_run_id", F.lit(ARGS["RUN_ID"]))
        .withColumn("processed_timestamp", F.current_timestamp())
    )

    invalid_condition = (
        F.col("Symbol").isNull()
        | F.col("Expiry Date").isNull()
        | F.col("DateTime").isNull()
        | F.col("Open").isNull()
        | F.col("High").isNull()
        | F.col("Low").isNull()
        | F.col("Close").isNull()
        | F.col("Volume").isNull()
        | F.col("Open Interest").isNull()
        | (F.col("Volume") < 0)
        | (F.col("Open Interest") < 0)
        | (F.col("High") < F.col("Low"))
        | (F.col("High") < F.col("Open"))
        | (F.col("High") < F.col("Close"))
        | (F.col("Low") > F.col("Open"))
        | (F.col("Low") > F.col("Close"))
    )

    invalid = common.filter(invalid_condition).withColumn(
        "quarantine_reason",
        F.concat_ws(
            ";",
            F.when(F.col("Symbol").isNull(), F.lit("missing_instrument_name")),
            F.when(F.col("Expiry Date").isNull(), F.lit("missing_expiry")),
            F.when(F.col("DateTime").isNull(), F.lit("invalid_datetime")),
            F.when(F.col("Volume").isNull() | (F.col("Volume") < 0), F.lit("invalid_volume")),
            F.when(
                F.col("Open Interest").isNull() | (F.col("Open Interest") < 0),
                F.lit("invalid_open_interest"),
            ),
            F.when(F.col("High") < F.col("Low"), F.lit("high_below_low")),
            F.when(F.col("High") < F.col("Open"), F.lit("high_below_open")),
            F.when(F.col("High") < F.col("Close"), F.lit("high_below_close")),
            F.when(F.col("Low") > F.col("Open"), F.lit("low_above_open")),
            F.when(F.col("Low") > F.col("Close"), F.lit("low_above_close")),
        ),
    )

    valid = common.filter(~invalid_condition)

    valid = valid.withColumn(
        "Ticker",
        F.concat(
            F.col("Symbol"),
            F.upper(F.date_format(F.col("Expiry Date"), "yyMMM")),
            F.lit("FUT"),
        ),
    )

    contract_window = Window.partitionBy("DateTime", "Symbol").orderBy(
        F.col("Expiry Date").asc()
    )
    valid = valid.withColumn("contract_rank", F.dense_rank().over(contract_window))

    roman_map = F.create_map(
        *[
            item
            for pair in [
                (F.lit(1), F.lit("I")),
                (F.lit(2), F.lit("II")),
                (F.lit(3), F.lit("III")),
                (F.lit(4), F.lit("IV")),
                (F.lit(5), F.lit("V")),
                (F.lit(6), F.lit("VI")),
                (F.lit(7), F.lit("VII")),
                (F.lit(8), F.lit("VIII")),
                (F.lit(9), F.lit("IX")),
                (F.lit(10), F.lit("X")),
            ]
            for item in pair
        ]
    )
    valid = valid.withColumn(
        "Contract Type",
        F.coalesce(roman_map[F.col("contract_rank")], F.col("contract_rank").cast("string")),
    )

    final_columns = [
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

    dedupe_window = Window.partitionBy("Ticker", "DateTime").orderBy(
        F.col("processed_timestamp").desc()
    )
    silver = (
        valid.select(*final_columns)
        .withColumn("_row_number", F.row_number().over(dedupe_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    silver_count = silver.count()
    invalid_count = invalid.count()
    duplicate_count = valid.count() - silver_count

    silver_base = ARGS["SILVER_BASE_PATH"].rstrip("/")
    silver_output = f"{silver_base}/futures_enriched"
    instrument_output = f"{silver_base}/instrument_master"
    quarantine_output = f"{silver_base}/quarantine"
    quality_output = f"{silver_base}/data_quality"

    (
        silver.repartition("trade_date")
        .write.mode("overwrite")
        .partitionBy("trade_date")
        .parquet(silver_output)
    )

    instrument_master = instruments_selected.withColumn(
        "snapshot_date", F.to_date(F.lit(ARGS["INSTRUMENT_DATE"]))
    ).withColumn("source_run_id", F.lit(ARGS["RUN_ID"]))
    (
        instrument_master.write.mode("overwrite")
        .partitionBy("snapshot_date")
        .parquet(instrument_output)
    )

    if invalid_count > 0:
        (
            invalid.write.mode("overwrite")
            .partitionBy("trade_date")
            .parquet(quarantine_output)
        )

    metrics = {
        "raw_market_rows": raw_market_count,
        "raw_instrument_rows": raw_instrument_count,
        "nfo_futures_rows": futures_count,
        "valid_silver_rows": silver_count,
        "quarantined_rows": invalid_count,
        "duplicate_rows_removed": duplicate_count,
    }
    write_quality_metrics(metrics, quality_output)

    log(
        "Bronze to Silver job completed",
        silver_output=silver_output,
        quarantine_output=quarantine_output,
        **metrics,
    )


try:
    main()
    JOB.commit()
except Exception:
    LOGGER.exception("Bronze to Silver job failed")
    raise
