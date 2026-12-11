"""reload_env() re-reads .env on every call, the way the DAGs' on_execute_callback uses it."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dataexpert_day1 import env


class ReloadEnvTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.file = Path(tmp.name) / ".env"
        self.enterContext(patch.object(env, "ENV_FILE", self.file))
        self.enterContext(patch.dict(os.environ, {"HOT_RELOAD_PROBE": "stale"}))

    def test_edit_applies_without_restart_and_overrides_process_env(self):
        self.file.write_text("HOT_RELOAD_PROBE=first\n")
        env.reload_env()
        self.assertEqual(os.environ["HOT_RELOAD_PROBE"], "first")
        self.file.write_text("HOT_RELOAD_PROBE=second\n")
        env.reload_env()
        self.assertEqual(os.environ["HOT_RELOAD_PROBE"], "second")

    def test_missing_env_file_is_a_noop(self):
        env.reload_env()
        self.assertEqual(os.environ["HOT_RELOAD_PROBE"], "stale")

    def test_accepts_the_airflow_context_argument(self):
        # Airflow calls on_execute_callback(context).
        self.file.write_text("HOT_RELOAD_PROBE=from_callback\n")
        env.reload_env({"ti": object()})
        self.assertEqual(os.environ["HOT_RELOAD_PROBE"], "from_callback")


if __name__ == "__main__":
    unittest.main()
