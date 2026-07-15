-- Zerodha Futures Redshift objects
-- Run once before enabling the Airflow Redshift load tasks.

CREATE SCHEMA IF NOT EXISTS market_data;
CREATE SCHEMA IF NOT EXISTS quant;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS market_data.fact_futures_eod (
    market_datetime      TIMESTAMP       NOT NULL,
    trade_date           DATE            NOT NULL,
    ticker               VARCHAR(128)    NOT NULL,
    symbol               VARCHAR(128)    NOT NULL,
    open_price           DOUBLE PRECISION,
    high_price           DOUBLE PRECISION,
    low_price            DOUBLE PRECISION,
    close_price          DOUBLE PRECISION,
    volume               BIGINT,
    open_interest        BIGINT,
    expiry_date          DATE,
    contract_type        VARCHAR(16),
    days_to_expiry       INTEGER,
    source_file          VARCHAR(1024),
    source_run_id        VARCHAR(512),
    processed_timestamp  TIMESTAMP,
    PRIMARY KEY (ticker, market_datetime)
)
DISTSTYLE AUTO
SORTKEY (trade_date, symbol, ticker, market_datetime);

CREATE TABLE IF NOT EXISTS market_data.stg_futures_eod (
    LIKE market_data.fact_futures_eod
);

CREATE TABLE IF NOT EXISTS audit.pipeline_run (
    dag_id                    VARCHAR(256),
    run_id                    VARCHAR(512),
    preferred_trade_date      DATE,
    actual_data_date          DATE,
    instrument_snapshot_date  DATE,
    fallback_used             BOOLEAN,
    source_data_key           VARCHAR(1024),
    source_instrument_key     VARCHAR(1024),
    bronze_data_uri           VARCHAR(2048),
    bronze_instrument_uri     VARCHAR(2048),
    status                    VARCHAR(64),
    started_timestamp         TIMESTAMP,
    completed_timestamp       TIMESTAMP
)
DISTSTYLE AUTO
SORTKEY (actual_data_date, started_timestamp);

CREATE OR REPLACE VIEW market_data.vw_futures_near_month AS
SELECT *
FROM market_data.fact_futures_eod
WHERE contract_type = 'I';

CREATE OR REPLACE VIEW market_data.vw_futures_next_month AS
SELECT *
FROM market_data.fact_futures_eod
WHERE contract_type = 'II';

CREATE OR REPLACE VIEW market_data.vw_futures_far_month AS
SELECT *
FROM market_data.fact_futures_eod
WHERE contract_type = 'III';
