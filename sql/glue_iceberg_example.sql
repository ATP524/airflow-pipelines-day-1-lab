-- Optional lab. Run sections separately; the AWS trust handoff is required.
-- Replace the sample AWS account/role/region. Use an instructor-owned sandbox.

-- 1. Instructor: configure the Glue Iceberg REST integration.
CREATE CATALOG INTEGRATION day1_glue_rest
  CATALOG_SOURCE = ICEBERG_REST
  TABLE_FORMAT = ICEBERG
  REST_CONFIG = (
    CATALOG_URI = 'https://glue.us-west-2.amazonaws.com/iceberg'
    CATALOG_API_TYPE = AWS_GLUE
    CATALOG_NAME = '123456789012'
    ACCESS_DELEGATION_MODE = VENDED_CREDENTIALS
  )
  REST_AUTHENTICATION = (
    TYPE = SIGV4
    SIGV4_IAM_ROLE = 'arn:aws:iam::123456789012:role/snowflake-day1-glue'
    SIGV4_SIGNING_REGION = 'us-west-2'
  )
  ENABLED = TRUE;

DESCRIBE CATALOG INTEGRATION day1_glue_rest;

-- STOP: Set the AWS role's trust policy using the IAM principal and external ID
-- from DESCRIBE. Provision the "bootcamp" Glue namespace and its writable
-- S3 location for vended credentials before proceeding. See the companion guide.

-- 2. Instructor: link the Glue namespace and create the writable table.
CREATE DATABASE day1_glue
  LINKED_CATALOG = (CATALOG = 'day1_glue_rest');

SHOW SCHEMAS IN DATABASE day1_glue;

CREATE ICEBERG TABLE IF NOT EXISTS day1_glue."bootcamp"."lesson_capture" (
    "source_mode" STRING NOT NULL,
    "snapshot_date" DATE NOT NULL,
    "lesson_id" BIGINT NOT NULL,
    "program_id" BIGINT NOT NULL,
    "title" STRING NOT NULL
)
PARTITION BY ("snapshot_date")
BASE_LOCATION = 's3://YOUR-LAB-BUCKET/bootcamp/lesson_capture/';

-- 3. Student: use a warehouse and the lab role granted access to the table.
-- Run this MERGE twice with the same input. The fixture has one row per key.
ALTER SESSION SET AUTOCOMMIT = TRUE;

MERGE INTO day1_glue."bootcamp"."lesson_capture" AS target
USING (
    SELECT 'fixture' AS source_mode, DATE '2026-01-01' AS snapshot_date,
           v.lesson_id, v.program_id, v.title
    FROM (VALUES (101, 10, 'Scheduling'), (102, 10, 'Retries'), (201, 20, 'Partitions'))
        AS v(lesson_id, program_id, title)
) AS src
ON  target."source_mode" = src.source_mode
AND target."snapshot_date" = src.snapshot_date
AND target."lesson_id" = src.lesson_id
WHEN NOT MATCHED THEN INSERT
    ("source_mode", "snapshot_date", "lesson_id", "program_id", "title")
VALUES
    (src.source_mode, src.snapshot_date, src.lesson_id, src.program_id, src.title);

-- Expect (3, 3) after both runs.
SELECT COUNT(*) AS rows_written, COUNT(DISTINCT "lesson_id") AS unique_lessons
FROM day1_glue."bootcamp"."lesson_capture"
WHERE "source_mode" = 'fixture' AND "snapshot_date" = DATE '2026-01-01';
