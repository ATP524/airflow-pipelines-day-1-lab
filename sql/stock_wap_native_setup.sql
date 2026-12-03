-- Run in the regular Snowflake database and schema configured for Airflow
-- (SNOWFLAKE_DATABASE / SNOWFLAKE_SCHEMA), not in DAY1_GLUE.
CREATE TABLE IF NOT EXISTS STOCK_WAP_PUBLISHED (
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
);
