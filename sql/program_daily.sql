INSERT INTO program_daily
    (source_mode, snapshot_date, program_id, lesson_count, added_lessons, removed_lessons)
WITH today AS (
    SELECT program_id, lesson_id FROM lesson_daily
    WHERE source_mode = ? AND snapshot_date = ?
),
yesterday AS (
    SELECT program_id, lesson_id FROM lesson_daily
    WHERE source_mode = ? AND snapshot_date = ?
),
membership AS (
    SELECT COALESCE(t.program_id, y.program_id) AS program_id,
           t.lesson_id AS today_id, y.lesson_id AS yesterday_id
    FROM today t FULL OUTER JOIN yesterday y
      ON t.program_id = y.program_id AND t.lesson_id = y.lesson_id
)
SELECT ?, ?, program_id, COUNT(today_id),
       SUM(CASE WHEN yesterday_id IS NULL THEN 1 ELSE 0 END),
       SUM(CASE WHEN today_id IS NULL THEN 1 ELSE 0 END)
FROM membership
GROUP BY program_id
