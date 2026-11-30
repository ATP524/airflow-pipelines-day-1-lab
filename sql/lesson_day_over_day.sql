-- The DAG supplies the assigned Iceberg table and binds the two UTC dates.
WITH dates AS (
    SELECT CAST(? AS DATE) AS previous_date, CAST(? AS DATE) AS current_date
),
previous_lessons AS (
    SELECT "lesson_id" AS lesson_id, "content_sha256" AS digest
    FROM {{snapshot_table}}
    WHERE "snapshot_date" = (SELECT previous_date FROM dates)
),
current_lessons AS (
    SELECT "lesson_id" AS lesson_id, "content_sha256" AS digest
    FROM {{snapshot_table}}
    WHERE "snapshot_date" = (SELECT current_date FROM dates)
),
previous_quality AS (
    SELECT COUNT(*) AS row_count, COUNT(DISTINCT lesson_id) AS unique_ids,
           COUNT(NULLIF(TRIM(digest), '')) AS hash_count
    FROM previous_lessons
),
current_quality AS (
    SELECT COUNT(*) AS row_count, COUNT(DISTINCT lesson_id) AS unique_ids,
           COUNT(NULLIF(TRIM(digest), '')) AS hash_count
    FROM current_lessons
),
changes AS (
    SELECT COALESCE(p.lesson_id, c.lesson_id) AS lesson_id,
           CASE
               WHEN p.lesson_id IS NULL THEN 'added'
               WHEN c.lesson_id IS NULL THEN 'removed'
               WHEN p.digest = c.digest THEN 'unchanged'
               ELSE 'changed'
           END AS status,
           p.digest AS previous_sha256,
           c.digest AS current_sha256
    FROM previous_lessons AS p
    FULL OUTER JOIN current_lessons AS c ON p.lesson_id = c.lesson_id
),
totals AS (
    SELECT COUNT(CASE WHEN status = 'added' THEN 1 END) AS added,
           COUNT(CASE WHEN status = 'removed' THEN 1 END) AS removed,
           COUNT(CASE WHEN status = 'changed' THEN 1 END) AS changed,
           COUNT(CASE WHEN status = 'unchanged' THEN 1 END) AS unchanged
    FROM changes
),
change_sample AS (
    SELECT lesson_id, status, previous_sha256, current_sha256
    FROM changes
    WHERE status <> 'unchanged'
    ORDER BY lesson_id
    LIMIT 25
)
SELECT p.row_count, p.unique_ids, p.hash_count,
       c.row_count, c.unique_ids, c.hash_count,
       t.added, t.removed, t.changed, t.unchanged,
       s.lesson_id, s.status, s.previous_sha256, s.current_sha256
FROM previous_quality AS p
CROSS JOIN current_quality AS c
CROSS JOIN totals AS t
LEFT JOIN change_sample AS s ON TRUE
ORDER BY s.lesson_id
