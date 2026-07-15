-- Replace the placeholders before running manually.
-- Airflow performs the same COPY and MERGE dynamically each day.

TRUNCATE TABLE market_data.stg_futures_eod;

COPY market_data.stg_futures_eod
FROM 's3://<TARGET_BUCKET>/<PLATFORM_PREFIX>/gold/redshift_exports/fact_futures_eod/trade_date=<YYYY-MM-DD>/'
IAM_ROLE '<REDSHIFT_IAM_ROLE_ARN>'
FORMAT AS PARQUET;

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
    market_datetime, trade_date, ticker, symbol,
    open_price, high_price, low_price, close_price,
    volume, open_interest, expiry_date, contract_type,
    days_to_expiry, source_file, source_run_id, processed_timestamp
) VALUES (
    source.market_datetime, source.trade_date, source.ticker, source.symbol,
    source.open_price, source.high_price, source.low_price, source.close_price,
    source.volume, source.open_interest, source.expiry_date, source.contract_type,
    source.days_to_expiry, source.source_file, source.source_run_id,
    source.processed_timestamp
);
