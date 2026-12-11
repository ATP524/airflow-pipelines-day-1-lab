"""Hot-reload the lab's .env at the start of each Airflow task, so edits apply without restarting Astro.

Wire it in as a DAG default (each task runs in its own process, so every task needs it):

    @dag(..., default_args={"on_execute_callback": reload_env})

Airflow's task runner calls it in the task process right before the task body runs. Library
code stays free of this side effect and just reads os.environ, so unit tests are unaffected.

Local-dev convenience only: .env values override the process environment, and a deployed
Airflow has no .env file (this is then a no-op). For production, use Airflow Connections,
Variables, or a secrets backend instead.
"""
from pathlib import Path

from dotenv import load_dotenv

ENV_FILE = Path(__file__).resolve().parents[2] / ".env"


def reload_env(context=None):
    """Re-read .env; its values win over the process environment (override=True)."""
    load_dotenv(dotenv_path=ENV_FILE, override=True)
