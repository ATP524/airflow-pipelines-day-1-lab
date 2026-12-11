"""Every DAG must re-read .env before each task, so config edits apply without restarting Astro.

A DAG added without `default_args={"on_execute_callback": reload_env}` fails here.
"""
from pathlib import Path

import pytest
from airflow.models import DagBag

from dataexpert_day1.env import reload_env

DAGS = Path(__file__).resolve().parents[2] / "dags"
EXEMPT = {"example_astronauts"}  # Astro's sample DAG; reads no environment config.


def _dags():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return sorted((dag_id, dag) for dag_id, dag in bag.dags.items() if dag_id not in EXEMPT)


@pytest.mark.parametrize("dag_id,dag", _dags(), ids=[dag_id for dag_id, _ in _dags()])
def test_every_task_reloads_env_before_executing(dag_id, dag):
    missing = []
    for task in dag.tasks:
        callbacks = task.on_execute_callback or []
        callbacks = [callbacks] if callable(callbacks) else callbacks
        if reload_env not in callbacks:
            missing.append(task.task_id)
    assert not missing, f"{dag_id}: tasks without the reload_env on_execute_callback: {missing}"
