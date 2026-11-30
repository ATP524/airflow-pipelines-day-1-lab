-- Instructor setup. Use an existing linked database if one is already provisioned.
-- GLUE_ICEBERG_INT must be a writable AWS Glue Iceberg REST integration.
CREATE DATABASE IF NOT EXISTS DAY1_GLUE
  LINKED_CATALOG = (CATALOG = 'GLUE_ICEBERG_INT');

-- Replace the namespace, table, and S3 prefix with the student's assigned values.
-- The Glue namespace and writable S3 location must already exist.
CREATE ICEBERG TABLE IF NOT EXISTS DAY1_GLUE."bootcamp"."lesson_snapshots_student" (
    "snapshot_date" DATE NOT NULL,
    "lesson_id" BIGINT NOT NULL,
    "program_id" BIGINT NOT NULL,
    "title" STRING NOT NULL,
    "content_sha256" STRING NOT NULL,
    "content_json" STRING NOT NULL
)
PARTITION BY ("snapshot_date")

-- For existing tables without the content column, have the owner add it as nullable:
-- ALTER ICEBERG TABLE DAY1_GLUE."bootcamp"."lesson_snapshots_student"
--     ADD COLUMN "content_json" STRING;

-- Replace BOOTCAMP_STUDENT with the assigned role and grant warehouse usage separately.
GRANT USAGE ON DATABASE DAY1_GLUE TO ROLE BOOTCAMP_STUDENT;
GRANT USAGE ON SCHEMA DAY1_GLUE."bootcamp" TO ROLE BOOTCAMP_STUDENT;
GRANT SELECT, INSERT ON TABLE DAY1_GLUE."bootcamp"."lesson_snapshots_student" TO ROLE BOOTCAMP_STUDENT;
