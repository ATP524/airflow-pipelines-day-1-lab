"""Exercise the embedding SQL locally with a stand-in for Cortex."""
import unittest
from datetime import date
from functools import partial

from dataexpert_day1 import lesson_embeddings
from dataexpert_publish_analytics import CREATE_LESSON_VECTORS_SQL, PROCESS_CHANGED_LESSONS_SQL

MODEL = lesson_embeddings.MODEL
prepare_changes = partial(lesson_embeddings.prepare_changes, sql=PROCESS_CHANGED_LESSONS_SQL)
create_vectors = partial(lesson_embeddings.create_vectors, sql=CREATE_LESSON_VECTORS_SQL)

PREVIOUS = date(2026, 1, 1)
TODAY = date(2026, 1, 2)
TARGET = '"lesson_snapshots"'


class LessonEmbeddingTests(unittest.TestCase):
    def setUp(self):
        import duckdb

        self.db = self.enterContext(duckdb.connect())
        self.calls = []

        def embed(model, content):
            self.calls.append((model, content))
            return f"vector for {content}"

        self.db.create_function("AI_EMBED", embed, [str, str], str, side_effects=True)
        self.db.execute(f"""CREATE TABLE {TARGET} (
            snapshot_date DATE, lesson_id BIGINT, content_sha256 VARCHAR, content_json VARCHAR
        )""")
        self.db.execute("""CREATE TABLE LESSON_EMBEDDINGS (
            lesson_id BIGINT, content_sha256 VARCHAR, model VARCHAR, embedding VARCHAR
        )""")
        self.db.execute("""CREATE TABLE LESSON_EMBEDDING_BATCH (
            run_id VARCHAR, lesson_id BIGINT, content_sha256 VARCHAR, content_json VARCHAR
        )""")
        self.db.executemany(f"INSERT INTO {TARGET} VALUES (?, ?, ?, ?)", [
            (PREVIOUS, 1, "same", "unchanged"),
            (PREVIOUS, 2, "old", "before edit"),
            (PREVIOUS, 3, "removed", "gone today"),
            (TODAY, 1, "same", "unchanged"),
            (TODAY, 2, "new", "after edit"),
        ])

    def test_full_delta_and_retry(self):
        self.db.executemany(f"INSERT INTO {TARGET} VALUES (?, ?, ?, ?)", [
            (TODAY, lesson_id, f"hash-{lesson_id}", f"new lesson {lesson_id}")
            for lesson_id in range(4, 34)
        ])
        batch = prepare_changes(self.db, TARGET, TODAY, "run-1")
        self.assertEqual(batch["lessons_prepared"], 31)
        self.assertEqual(prepare_changes(self.db, TARGET, TODAY, "run-1"), batch)
        self.assertEqual(self.calls, [])
        self.assertEqual(create_vectors(self.db, batch)["embeddings_written"], 31)
        self.assertCountEqual(self.calls, [(MODEL, "after edit")] + [
            (MODEL, f"new lesson {lesson_id}") for lesson_id in range(4, 34)
        ])
        self.assertEqual(create_vectors(self.db, batch)["embeddings_written"], 0)
        replay = prepare_changes(self.db, TARGET, TODAY, "run-2")
        self.assertEqual(replay["lessons_prepared"], 0)
        self.assertEqual(create_vectors(self.db, replay)["embeddings_written"], 0)
        self.assertEqual(len(self.calls), 31)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM LESSON_EMBEDDINGS").fetchone(), (31,))

    def test_missing_content_fails_before_embedding(self):
        self.db.execute(f"UPDATE {TARGET} SET content_json = NULL WHERE snapshot_date = ? AND lesson_id = 2",
                        (TODAY,))
        with self.assertRaisesRegex(ValueError, "no stored content"):
            prepare_changes(self.db, TARGET, TODAY, "bad-run")
        self.assertEqual(self.calls, [])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM LESSON_EMBEDDING_BATCH").fetchone(), (0,))
