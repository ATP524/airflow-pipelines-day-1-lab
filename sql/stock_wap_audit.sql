-- Day 2: inspect the stock ticker audit branch in Snowflake.
-- Run the examples separately in a worksheet. The values below come from one run;
-- update them from a new run's write task XCom before reusing the worksheet:
--   table:  DAY1_GLUE."atp524"."stock_tickers_lab" (Snowflake Iceberg table mapped
--           to the Glue table configured in STOCK_WAP_TABLE).
--   branch: 'audit_bd2ec85e843925d6edbda13750a3ab45' (case-sensitive, from XCom).
--   date:   '2026-12-10' (from the same XCom).
--   version: 5097686403645810450 (snapshot_id) and 7120096528943633573 (base_id).
--           Paste the full integers, not quoted strings or rounded values.
--
-- Snowflake discovers external refs on refresh. If needed and your role can
-- refresh the Glue-backed table manually, run:
-- ALTER ICEBERG TABLE DAY1_GLUE."atp524"."stock_tickers_lab" REFRESH;
--
-- The DAG deletes the audit branch after publish. Read by branch name before
-- publish or after a failed audit; read by snapshot ID while it is retained.
-- https://docs.snowflake.com/en/user-guide/tables-iceberg-time-travel

SET audit_date = TO_DATE('2026-12-10');

-- 1. Preview the staged partition by branch name.
SELECT "ticker", "name", "market", "locale", "currency_name", "primary_exchange"
FROM DAY1_GLUE."atp524"."stock_tickers_lab"
    AT (VERSION_REF => 'audit_bd2ec85e843925d6edbda13750a3ab45')
WHERE "date" = $audit_date
ORDER BY "ticker"
LIMIT 50;

-- 2. Read the exact audited snapshot, even if the branch later moves or is dropped.
SELECT "market" AS market_name, COUNT(*) AS ticker_rows
FROM DAY1_GLUE."atp524"."stock_tickers_lab"
    AT (VERSION => 5097686403645810450)
WHERE "date" = $audit_date
GROUP BY "market"
ORDER BY ticker_rows DESC, market_name;

-- 3. Check the audit snapshot using the same rules as the DAG. Yesterday's
-- baseline comes from the main snapshot captured at write time, not today's main.
WITH staged AS (
    SELECT "ticker" AS ticker, "locale" AS locale, "currency_name" AS currency_name,
           "market" AS market, "primary_exchange" AS primary_exchange, "name" AS name
    FROM DAY1_GLUE."atp524"."stock_tickers_lab"
        AT (VERSION => 5097686403645810450)
    WHERE "date" = $audit_date
),
yesterday AS (
    SELECT COUNT(*) AS previous_rows
    FROM DAY1_GLUE."atp524"."stock_tickers_lab"
        AT (VERSION => 7120096528943633573)
    WHERE "date" = DATEADD(day, -1, $audit_date)
),
checks AS (
    SELECT
        COUNT(*) AS staged_rows,
        COUNT(*) > 0 AS there_is_data,
        COUNT(*) = COUNT(DISTINCT ticker)
            AND COUNT(IFF(NULLIF(TRIM(ticker), '') IS NULL, 1, NULL)) = 0
            AS is_deduplicated,
        COUNT(IFF(locale = 'us' AND market <> 'indices' AND COALESCE(LOWER(currency_name), '') <> 'usd', 1, NULL)) = 0
            AS all_us_locales_in_us_currency,
        COUNT(IFF(market = 'stocks' AND NULLIF(TRIM(primary_exchange), '') IS NULL, 1, NULL)) = 0
            AS all_stocks_have_exchange,
        COUNT(IFF(market = 'otc' AND COALESCE(primary_exchange, 'empty') NOT IN ('Grey Market', 'OTC Link'), 1, NULL)) = 0
            AS all_otc_in_grey_or_otc_link,
        COUNT(IFF(market = 'stocks' AND NULLIF(TRIM(name), '') IS NULL, 1, NULL)) = 0
            AS all_stocks_have_name
    FROM staged
)
SELECT
    checks.*,
    yesterday.previous_rows,
    staged_rows * 100 >= yesterday.previous_rows * 95 AS tickers_are_growing,
    there_is_data AND is_deduplicated AND all_us_locales_in_us_currency
        AND all_stocks_have_exchange AND all_otc_in_grey_or_otc_link
        AND all_stocks_have_name AND tickers_are_growing AS all_checks
FROM checks CROSS JOIN yesterday;

-- 4. Compare the staged partition with the currently published partition.
SELECT 'audit' AS table_ref, COUNT(*) AS ticker_rows
FROM DAY1_GLUE."atp524"."stock_tickers_lab"
    AT (VERSION_REF => 'audit_bd2ec85e843925d6edbda13750a3ab45')
WHERE "date" = $audit_date
UNION ALL
SELECT 'main', COUNT(*)
FROM DAY1_GLUE."atp524"."stock_tickers_lab"
WHERE "date" = $audit_date;
