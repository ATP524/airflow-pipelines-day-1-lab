-- Native Snowflake target for the Day 2 stock-price homework.
--
-- Run this in the schema configured by SNOWFLAKE_DATABASE / SNOWFLAKE_SCHEMA
-- (the lab schema), NOT in the Glue-linked database: this table is native
-- Snowflake, not Iceberg.
--
-- Grain: one row per (trade_date, ticker). `publish` replaces exactly one
-- trade_date per transaction, so a replay of the same date rewrites that date
-- and nothing else.
--
-- Precision choices:
--   * prices are fixed-point NUMBER(18, 6), not FLOAT. Exact decimals keep
--     HASH_AGG fingerprints stable across replays; floats can round
--     differently after a reload and make an idempotent replay look changed.
--     6 decimals covers the feed's values with room to spare.
--   * volume is NUMBER(38, 6) because the provider can return fractional
--     volume; scale 6 represents it without truncation.
--   * ticker_snapshot_id is NUMBER(38, 0), which holds the full 64-bit Iceberg
--     snapshot ID exactly. Do not store it as a string or a float.
--
-- Snowflake records PRIMARY KEY / NOT NULL as metadata: NOT NULL is enforced,
-- PRIMARY KEY is not. Uniqueness is guaranteed by the publish transaction
-- (delete the date, insert the audited candidate, verify count + fingerprint).
CREATE TABLE IF NOT EXISTS STOCK_PRICES_PUBLISHED (
    trade_date          DATE            NOT NULL,
    ticker              VARCHAR(32)     NOT NULL,
    open_price          NUMBER(18, 6)   NOT NULL,
    high_price          NUMBER(18, 6)   NOT NULL,
    low_price           NUMBER(18, 6)   NOT NULL,
    close_price         NUMBER(18, 6)   NOT NULL,
    volume              NUMBER(38, 6)   NOT NULL,
    ticker_snapshot_id  NUMBER(38, 0)   NOT NULL,
    adjusted            BOOLEAN         NOT NULL,
    provider_timestamp  TIMESTAMP_NTZ   NULL,     -- Massive "t", kept for debugging
    vwap                NUMBER(18, 6)   NULL,     -- Massive "vw", optional
    ingested_at         TIMESTAMP_TZ    NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT stock_prices_published_pk PRIMARY KEY (trade_date, ticker)
);

-- Replay checks fingerprint the business columns only. ingested_at changes on
-- every reload by design and must never be part of a replay comparison.
--   SELECT COUNT(*),
--          HASH_AGG(trade_date, ticker, open_price, high_price, low_price,
--                   close_price, volume, ticker_snapshot_id, adjusted)
--   FROM STOCK_PRICES_PUBLISHED WHERE trade_date = DATE '2026-12-11';
--
-- Staging is per-run and transient, created by the write task
-- (STOCK_PRICES_STAGE_<run_id>), never in this file: it must not outlive the
-- run or be confused with the published table.
