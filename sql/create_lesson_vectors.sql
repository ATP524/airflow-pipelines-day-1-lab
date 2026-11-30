-- Bind the Airflow run ID. The DAG supplies the constant Cortex model name.
MERGE INTO LESSON_EMBEDDINGS AS target
USING (
    SELECT lesson_id, content_sha256, content_json
    FROM LESSON_EMBEDDING_BATCH
    WHERE run_id = ?
) AS src
ON target.lesson_id = src.lesson_id
   AND target.content_sha256 = src.content_sha256
   AND target.model = '{{model}}'
WHEN NOT MATCHED THEN INSERT (lesson_id, content_sha256, model, embedding)
VALUES (src.lesson_id, src.content_sha256, '{{model}}',
        AI_EMBED('{{model}}', src.content_json))
