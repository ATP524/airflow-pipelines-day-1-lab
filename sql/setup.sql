CREATE TABLE IF NOT EXISTS lesson_daily (
  source_mode VARCHAR NOT NULL, snapshot_date DATE NOT NULL,
  lesson_id DECIMAL(38, 0) NOT NULL, program_id DECIMAL(38, 0) NOT NULL,
  title VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot_days (
  source_mode VARCHAR NOT NULL, snapshot_date DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS program_daily (
  source_mode VARCHAR NOT NULL, snapshot_date DATE NOT NULL,
  program_id DECIMAL(38, 0) NOT NULL, lesson_count DECIMAL(38, 0) NOT NULL,
  added_lessons DECIMAL(38, 0) NOT NULL, removed_lessons DECIMAL(38, 0) NOT NULL
);

CREATE TABLE IF NOT EXISTS program_cumulative (
  source_mode VARCHAR NOT NULL, snapshot_date DATE NOT NULL,
  program_id DECIMAL(38, 0) NOT NULL, lesson_count DECIMAL(38, 0) NOT NULL,
  first_seen DATE NOT NULL, last_seen DATE NOT NULL,
  days_present DECIMAL(38, 0) NOT NULL, lesson_days DECIMAL(38, 0) NOT NULL
);
