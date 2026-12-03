-- Optional Snowflake setup. The Airflow write task creates this table if needed.
-- DAY1_GLUE must be a writable Glue REST catalog-linked database, and the
-- Glue namespace must already exist. Match the schema and table to STOCK_WAP_TABLE.
CREATE ICEBERG TABLE IF NOT EXISTS DAY1_GLUE."bootcamp"."branching_stock_tickers" (
    "active"           BOOLEAN,
    "cik"              STRING,
    "composite_figi"   STRING,
    "currency_name"    STRING,
    "last_updated_utc" STRING,
    "locale"           STRING,
    "market"           STRING,
    "name"             STRING,
    "primary_exchange" STRING,
    "share_class_figi"  STRING,
    "ticker"           STRING,
    "type"             STRING,
    "date"             DATE
)
PARTITION BY ("date");
