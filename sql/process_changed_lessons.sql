-- Bind the Airflow run ID, current date, previous date, and embedding model.
INSERT INTO LESSON_EMBEDDING_BATCH (run_id, lesson_id, content_sha256, content_json)
SELECT cfg.run_id, c."lesson_id", c."content_sha256", c."content_json"
FROM {{snapshot_table}} AS c
CROSS JOIN (
    SELECT CAST(? AS VARCHAR) AS run_id, CAST(? AS DATE) AS snapshot_date,
           CAST(? AS DATE) AS previous_date, CAST(? AS VARCHAR) AS model
) AS cfg
WHERE c."snapshot_date" = cfg.snapshot_date
  AND NOT EXISTS (
      SELECT 1 FROM {{snapshot_table}} AS p
      WHERE p."snapshot_date" = cfg.previous_date
        AND p."lesson_id" = c."lesson_id"
        AND p."content_sha256" = c."content_sha256"
  )
  AND NOT EXISTS (
      SELECT 1 FROM LESSON_EMBEDDINGS AS e
      WHERE e.lesson_id = c."lesson_id"
        AND e.content_sha256 = c."content_sha256"
        AND e.model = cfg.model
  )
