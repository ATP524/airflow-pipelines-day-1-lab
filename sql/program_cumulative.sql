INSERT INTO program_cumulative
    (source_mode, snapshot_date, program_id, lesson_count, first_seen, last_seen,
     days_present, lesson_days)
WITH today AS (
    SELECT program_id, lesson_count FROM program_daily
    WHERE source_mode = ? AND snapshot_date = ? AND lesson_count > 0
),
yesterday AS (
    SELECT program_id, first_seen, last_seen, days_present, lesson_days
    FROM program_cumulative
    WHERE source_mode = ? AND snapshot_date = ?
)
SELECT ?, ?, COALESCE(t.program_id, y.program_id), COALESCE(t.lesson_count, 0),
       COALESCE(y.first_seen, CAST(? AS DATE)),
       CASE WHEN t.program_id IS NOT NULL THEN CAST(? AS DATE) ELSE y.last_seen END,
       COALESCE(y.days_present, 0) + CASE WHEN t.program_id IS NULL THEN 0 ELSE 1 END,
       COALESCE(y.lesson_days, 0) + COALESCE(t.lesson_count, 0)
FROM today t FULL OUTER JOIN yesterday y ON t.program_id = y.program_id
