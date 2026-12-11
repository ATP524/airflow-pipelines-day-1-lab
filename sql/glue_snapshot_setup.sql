-- Student setup: run in a Snowflake worksheet before the first snapshot run.
-- Replace your_username with your Glue namespace (usually your Snowflake username in lowercase) and
-- match GLUE_ICEBERG_SCHEMA and GLUE_ICEBERG_TABLE in .env. Keep the double quotes:
-- Glue names are lowercase. You own the table you create, so no grants are needed.
--PURPOSE: iceberg is open table format and everything can query it.
-- Next step: want to make sure we can extract lessons data from the API and store it in iceberg table.
CREATE ICEBERG TABLE IF NOT EXISTS DAY1_GLUE."your_username"."lesson_snapshots" (
    "snapshot_date" DATE NOT NULL,
    "lesson_id" BIGINT NOT NULL,
    "program_id" BIGINT NOT NULL,
    "title" STRING NOT NULL,
    "content_sha256" STRING NOT NULL,
    "content_json" STRING NOT NULL
)
PARTITION BY
    ("snapshot_date");

-- For an older table without the content column, add it as nullable before the next snapshot:
-- ALTER ICEBERG TABLE DAY1_GLUE."your_username"."lesson_snapshots"
--     ADD COLUMN "content_json" STRING;
-- Instructor only. Students do not run anything below this line.
-- Link the database once (GLUE_ICEBERG_INT must be a writable AWS Glue Iceberg REST integration):
-- CREATE DATABASE IF NOT EXISTS DAY1_GLUE
--   LINKED_CATALOG = (CATALOG = 'GLUE_ICEBERG_INT');
-- For a table the instructor creates for a student, grant the student's role access:
-- GRANT USAGE ON DATABASE DAY1_GLUE TO ROLE <student_role>;
-- GRANT USAGE ON SCHEMA DAY1_GLUE."<namespace>" TO ROLE <student_role>;
-- GRANT SELECT, INSERT ON TABLE DAY1_GLUE."<namespace>"."<table>" TO ROLE <student_role>;