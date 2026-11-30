-- Run in the regular Snowflake database/schema configured in the DAG's .env,
-- not the Glue-linked database. Use a dedicated workspace per student/team.
CREATE TABLE IF NOT EXISTS LESSON_EMBEDDINGS (
    lesson_id BIGINT NOT NULL,
    content_sha256 VARCHAR(64) NOT NULL,
    model VARCHAR NOT NULL,
    embedding VECTOR(FLOAT, 1024) NOT NULL
);

CREATE TABLE IF NOT EXISTS LESSON_EMBEDDING_BATCH (
    run_id VARCHAR NOT NULL,
    lesson_id BIGINT NOT NULL,
    content_sha256 VARCHAR(64) NOT NULL,
    content_json VARCHAR
);

-- If the student role does not own the tables, grant it access.
GRANT SELECT, INSERT, DELETE ON TABLE LESSON_EMBEDDING_BATCH TO ROLE BOOTCAMP_STUDENT;
-- Replace BOOTCAMP_STUDENT with the assigned role.
GRANT SELECT, INSERT ON TABLE LESSON_EMBEDDINGS TO ROLE BOOTCAMP_STUDENT;
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_EMBED_USER TO ROLE BOOTCAMP_STUDENT;
