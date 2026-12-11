# Backlog

Known, non-blocking problems and follow-ups for this lab. Tests that cover a known problem
carry the matching ID (`BL-n`) in their `xfail`/`skip` reason, so grep for the ID to find them.
Strict `xfail` markers fail once the problem is fixed, which is the cue to remove the marker
and move the item to **Done**.

Personal notes for this fork: keep this file out of pull requests to `upstream`.
Never put credentials or account details here.

## Open

### BL-1: Identifier quoting mismatch
- **Symptom:** two tests expect quoted identifiers (`"DAY1_GLUE"."bootcamp"."x"`), but
  `snapshot_target()` returns them unquoted.
- **Where:** `dags/dataexpert_day1/glue_snapshots.py` (`snapshot_target`);
  `tests/test_glue_snapshots.py::test_target_validation`;
  `tests/test_snapshot_dependencies.py::test_required_windows_cross_utc_month_boundary`.
  `_table_name()` in `dags/wap_day2/stock_wap_audit.py` has the same unquoted pattern.
- **Note:** already true in the committed code, not caused by the `.env` hot-reload work.
- **Clue:** `glue_snapshots.py:24` is `parts.append(f'{value}')`, an f-string that does nothing, and the
  comment at line 17 says "quoted names". The quotes were probably stripped mechanically.
- **Next steps:** find when the quotes were removed (`git log -S` on that file). Then, in a Snowflake
  worksheet, try the unquoted and the quoted form of `DAY1_GLUE.<schema>.<table>` to see which one the
  linked Glue database accepts.
- **Decide:** is the code or the test correct? Then fix it and remove both `expectedFailure` markers.
- **Status:** tests marked `expectedFailure`.

### BL-2: `test_stock_wap.py` cannot run in `.venv`
- **Symptom:** the in-memory pyiceberg catalog needs SQLAlchemy 2.x. `.venv` fails with
  `cannot import name 'ColumnElement' from 'sqlalchemy'`.
- **Where:** `tests/test_stock_wap.py` (`catalog` fixture); `requirements.txt` says SQLAlchemy is
  managed by Astro Runtime's Airflow constraints.
- **Fix:** run these tests in the Astro environment, or install `pyiceberg[sql-sqlite]` with a
  compatible SQLAlchemy.
- **Status:** the six tests that use the `catalog` fixture are skipped with this ID when SQLAlchemy < 2.0.

### BL-3: DAGs do not set `retries >= 2`
- **Symptom:** Astro's template test `test_dag_retries` fails for six DAGs.
- **Where:** `tests/dags/test_dag_example.py` (`RETRIES_BACKLOG`); every DAG in `dags/` except
  `example_astronauts`.
- **Decide:** set `default_args["retries"] >= 2` on each DAG, or relax or remove the template test.
- **Status:** the six DAGs are marked strict `xfail`.

### BL-4: Test setup instructions are incomplete
- **Symptom:** the README runs `python -m unittest discover -s tests`, but `tests/test_stock_wap.py`
  and `tests/test_stock_wap_native.py` import `pytest`. The install line omits `pytest`.
  `.venv` also lacks `duckdb`, `numpy`, and `pytest`, so about nine tests cannot run there.
- **Where:** `README.md` ("Local checks").
- **Fix:** document one runner (`pytest`) and its dependencies.

### BL-5: Docs still say to restart Astro after editing `.env`
- **Where:** `dags/wap_day2/README.md:24`, `README.md:123`, and the comments in `.env.example`.
- **Fix:** update once BL-6 settles the config approach.

### BL-6: Replace the `.env` hot-reload with Airflow Connections and Variables
- **Why:** `reload_env` (wired as `on_execute_callback` on every DAG) is a local-dev convenience.
  The production approach reads config from Airflow at task runtime: no restart, no `.env` file.
- **Plan:** Snowflake settings and PAT go to an Airflow Connection; AWS keys go to an AWS Connection;
  `STOCK_WAP_TABLE`, `GLUE_ICEBERG_*`, `MASSIVE_API_KEY`, `DATAEXPERT_API_KEY` go to Variables
  (secrets masked). Then remove `reload_env`, the callbacks, `tests/dags/test_env_reload_callback.py`,
  and the `python-dotenv` line in `requirements.txt`.

### BL-7: Verify hot-reload in a live Airflow run, then commit
- **Verify:** edit `STOCK_WAP_TABLE` in `.env` to an invalid value (for example `bad`), trigger
  `dataexpert_stock_wap`, and expect the `write` task to fail with
  `ValueError: Set STOCK_WAP_TABLE ...`. Then restore the value and re-run. This proves `.env` is re-read
  without restarting Astro, and it creates no Glue tables.
- **Commit:** use a new branch on the fork and stage only the intended files. Do not commit `.env`.
  Leave `sql/glue_snapshot_setup.sql` (an earlier edit of yours) for you to decide. Keep this file out of
  any pull request to `upstream`.
- **Status:** nothing is committed yet. The unit tests and the DAG wiring are verified
  (`53 passed, 6 skipped, 8 xfailed`).

## Done

_Nothing yet._
