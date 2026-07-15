"""Static contract checks that do not require Airflow or AWS Glue runtimes."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_required_files_exist() -> None:
    required = [
        ROOT / "dags" / "zerodha_futures_medallion_pipeline.py",
        ROOT / "glue_jobs" / "bronze_to_silver.py",
        ROOT / "glue_jobs" / "silver_to_gold.py",
        ROOT / "sql" / "redshift" / "001_create_objects.sql",
    ]
    missing = [str(path) for path in required if not path.exists()]
    assert not missing, f"Missing files: {missing}"


def test_business_keys_are_preserved() -> None:
    silver_code = (ROOT / "glue_jobs" / "bronze_to_silver.py").read_text()
    gold_code = (ROOT / "glue_jobs" / "silver_to_gold.py").read_text()
    assert 'F.upper(F.col("exchange")) == F.lit("NFO")' in silver_code
    assert '.contains("FUT")' in silver_code
    assert 'Window.partitionBy("DateTime", "Symbol")' in silver_code
    assert 'Window.partitionBy("Ticker", "DateTime")' in silver_code
    assert 'Window.partitionBy("Ticker", "DateTime")' in gold_code
