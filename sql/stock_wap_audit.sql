-- Day 2: inspect the stock ticker audit branch in Snowflake.
-- Run the examples separately in a worksheet. Replace:
--   DAY1_GLUE."bootcamp"."branching_stock_tickers" with the Snowflake Iceberg
--       table mapped to the same Glue table configured in STOCK_WAP_TABLE.
--   'audit_REPLACE_ME' with the case-sensitive branch from the write task's XCom.
--   '2026-01-02' with the date from that same XCom.
--   123456789 and 987654321 with snapshot_id and base_id, respectively.
--       Paste the full integers, not quoted strings or rounded values.
--
-- Snowflake discovers external refs on refresh. If needed and your role can
-- refresh the Glue-backed table manually, run:
-- ALTER ICEBERG TABLE DAY1_GLUE."bootcamp"."branching_stock_tickers" REFRESH;
--
-- The DAG deletes the audit branch after publish. Read by branch name before
-- publish or after a failed audit; read by snapshot ID while it is retained.
-- https://docs.snowflake.com/en/user-guide/tables-iceberg-time-travel

SET audit_date = TO_DATE('2026-01-02');

-- 1. Preview the staged partition by branch name.
SELECT "ticker", "name", "market", "locale", "currency_name", "primary_exchange"
FROM DAY1_GLUE."bootcamp"."branching_stock_tickers"
    AT (VERSION_REF => 'audit_REPLACE_ME')
WHERE "date" = $audit_date
ORDER BY "ticker"
LIMIT 50;

-- 2. Read the exact audited snapshot, even if the branch later moves or is dropped.
SELECT "market" AS market_name, COUNT(*) AS ticker_rows
FROM DAY1_GLUE."bootcamp"."branching_stock_tickers"
    AT (VERSION => 123456789)
WHERE "date" = $audit_date
GROUP BY "market"
ORDER BY ticker_rows DESC, market_name;

-- 3. Check the audit snapshot using the same rules as the DAG. Yesterday's
-- baseline comes from the main snapshot captured at write time, not today's main.
WITH staged AS (
    SELECT "ticker" AS ticker, "locale" AS locale, "currency_name" AS currency_name,
           "market" AS market, "primary_exchange" AS primary_exchange, "name" AS name
    FROM DAY1_GLUE."bootcamp"."branching_stock_tickers"
        AT (VERSION => 123456789)
    WHERE "date" = $audit_date
),
yesterday AS (
    SELECT COUNT(*) AS previous_rows
    FROM DAY1_GLUE."bootcamp"."branching_stock_tickers"
        AT (VERSION => 987654321)
    WHERE "date" = DATEADD(day, -1, $audit_date)
),
checks AS (
    SELECT
        COUNT(*) AS staged_rows,
        COUNT(*) > 0 AS there_is_data,
        COUNT(*) = COUNT(DISTINCT ticker)
            AND COUNT(IFF(NULLIF(TRIM(ticker), '') IS NULL, 1, NULL)) = 0
            AS is_deduplicated,
        COUNT(IFF(locale = 'us' AND COALESCE(UPPER(currency_name), '') <> 'USD', 1, NULL)) = 0
            AS all_us_locales_in_us_currency,
        COUNT(IFF(market = 'stocks' AND NULLIF(TRIM(primary_exchange), '') IS NULL, 1, NULL)) = 0
            AS all_stocks_have_exchange,
        COUNT(IFF(market = 'otc' AND NULLIF(TRIM(primary_exchange), '') IS NOT NULL, 1, NULL)) = 0
            AS all_otc_not_on_exchange,
        COUNT(IFF(market = 'stocks' AND NULLIF(TRIM(name), '') IS NULL, 1, NULL)) = 0
            AS all_stocks_have_name
    FROM staged
)
SELECT
    checks.*,
    yesterday.previous_rows,
    staged_rows * 100 >= yesterday.previous_rows * 95 AS tickers_are_growing,
    there_is_data AND is_deduplicated AND all_us_locales_in_us_currency
        AND all_stocks_have_exchange AND all_otc_not_on_exchange
        AND all_stocks_have_name AND tickers_are_growing AS all_checks
FROM checks CROSS JOIN yesterday;

-- 4. Compare the staged partition with the currently published partition.
SELECT 'audit' AS table_ref, COUNT(*) AS ticker_rows
FROM DAY1_GLUE."bootcamp"."branching_stock_tickers"
    AT (VERSION_REF => 'audit_REPLACE_ME')
WHERE "date" = $audit_date
UNION ALL
SELECT 'main', COUNT(*)
FROM DAY1_GLUE."bootcamp"."branching_stock_tickers"
WHERE "date" = $audit_date;
