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
- **Status:** committed in `632c5a7` (2026-12-11). The live-run verification above is still outstanding.

### BL-8: `scheduled__2026-12-11T00:00:00` run failed
- **Where:** `dataexpert_stock_wap` → Runs → 2026-12-11, DAG version v1.
- **Next:** open the failed task's log and diagnose. The 2026-12-11 partition is missing.

### BL-9: Worksheet checks more than the DAG enforces
- **Symptom:** `sql/stock_wap_audit.sql` requires every `market = 'stocks'` row to have a
  `primary_exchange` and a `name` (lines 62 and 66). The Python audit (`CHECKS_SQL`) has neither, and
  `dedupe_and_clean()` doesn't fill them. So `all_checks` can be FALSE on a workbook run while the DAG
  publishes successfully.
- **Decide:** add both rules to `CHECKS_SQL` so publish blocks them, or drop them from the worksheet.
  Optionally query the published table first to see whether real data has the gaps.

### BL-11: The generated Day 2 course-search DAG stops at lab step 7
- **Where:** `dags/dataexpert_course_search_pipeline.py`, `dags/dataexpert_day2/`,
  `tests/test_day2_pipeline.py`. All three paths are gitignored: the DAG stays local and is not
  committed, per the lab's instruction.
- **Scope:** steps 1–7 of the Day 2 Unstructured Data Lab — setup, catalog and lesson ingest,
  transcript chunking, slide parsing, corpus, embeddings, and Cortex Search create-or-refresh.
- **Not orchestrated:** steps 8–9 (`ask_course`, `run_search_eval`), 10–11 (slide images and
  image search), and 12–13 (videos and 30-second clips). Add them as further tasks if the lab
  asks for them; each needs its own workbook before it can be scheduled.
- **On the first run, the whole corpus re-embeds once.** `text_embeddings` gains a `text_sha256`
  column; rows written by the lab have no hash, so nothing proves their text is current. That is
  about 337 `AI_EMBED` calls for program 908. Later runs embed only new or changed rows. The
  delete-and-insert is one transaction, so a failed embed leaves the old rows in place.
- **An existing service keeps its definition.** The DDL is a plain `CREATE`, issued only when
  `SHOW CORTEX SEARCH SERVICES` finds nothing (this account rejects `IF NOT EXISTS` here).
  Changing the warehouse, model, target lag, service name, or source query needs one run with
  `{"recreate_service": true}` — otherwise the old definition is kept and only refreshed.
- **Status:** built and tested offline (73 tests). Live runs through v8; the run-record write
  is the last item under verification.

### BL-13: The price feed returns two different bars for one ticker
- **Where:** `dags/wap_day2/stock_prices_feed.py`, `dags/wap_day2/stock_prices_audit.py`.
- **Symptom:** the 2026-12-11 grouped response contains two different bars for `TPC` with the same
  timestamp and wildly different values (`97.59` vs `15.64`, volume `1,035,327` vs `624,413`), and
  two different bars for `BCPC`. Two securities, one symbol. Nothing in the payload distinguishes
  them, so neither can be preferred.
  *(Observed on the first successful run: `ambiguous: 2` of 13,271 eligible — both excluded.)*
- **Handling now:** the symbol is quarantined — excluded from the stage, counted (`ambiguous`),
  named with both signatures in the task log, and gated by an audit rule that blocks publish
  above 0.5% of eligible symbols. A few exclusions publish correct-but-partial data; a large
  share fails the run.
- **Open:** decide whether `TPC` should be excluded from the eligible universe (a symbol-level
  denylist keyed by date), whether the ticker table carries a field that can disambiguate, or
  whether the provider has a corrected endpoint. Until then the partition is missing that one
  symbol, and the run record says so.

### BL-14: The published universe holds symbol spellings that differ only by case or whitespace
- **Where:** upstream capture (`dataexpert_stock_wap` → `stock_tickers_lab`); observed by the price
  homework's eligible-universe query.
- **Symptom:** on 2026-12-11 the eligible filter returns `COUNT(DISTINCT "ticker") = 13,273` but
  `COUNT(DISTINCT UPPER(TRIM("ticker"))) = 13,271` with 0 blank rows — two pairs of the same symbol
  stored in different spellings.
- **Impact now:** none on published data. `normalise_ticker` collapses them before matching, so the
  price partition has one row per symbol; the DAG reports 13,271 eligible, which is the normalised
  count.
- **Open:** find the two pairs
  (`GROUP BY UPPER(TRIM("ticker")) HAVING COUNT(DISTINCT "ticker") > 1`) and fix the capture so the
  universe has one spelling per symbol. Until then, any count that compares raw distinct tickers to
  normalised ones will differ by 2.

## Key principles
Running notes, newest first. These are lessons to reuse, not open work.

- **2026-12-12 — A run record has two authors, and they do not overlap.** A person supplies the
  intent before the run; the DAG supplies the outcome after it. Airflow 3.1 only lets a person set
  the UI run note (REST-only, authenticated), so the machine half lives in
  `course_search_run_log`, where it can be queried and joined. Copying exception text into either
  one is how a log field becomes a leak.
- **2026-12-12 — Record the expected result, not just the result.** "max_lessons=2" is only
  meaningful next to "lessons_checked=2"; without the expectation, a reader cannot tell a deliberate
  narrow run from a config that silently did not apply.
- **2026-12-12 — Rebuild the free tables, refresh the paid index.** A corpus table costs no AI
  calls, so rewriting it every run is how the pipeline stays accurate. An embedding table and a
  Cortex Search index cost money, so they keep their rows: delete only what the corpus no longer
  backs, embed only new or changed text, and `REFRESH` the index instead of recreating it.
- **2026-12-12 — A stable table is part of the interface.** `CREATE OR REPLACE TABLE` drops the
  table, and a Cortex Search service reads its source by name. Keeping the table and rewriting its
  rows is what lets an existing service keep its index. The same applies to any table a
  Snowflake-managed object points at.
- **2026-12-12 — A hash is what makes an incremental rebuild correct.** Chunk and slide IDs are
  stable names, so a re-worded chunk keeps its ID and an ID-based "already embedded" check would
  miss the change. `SHA2(search_text)` is the thing that says the text behind an ID moved.
- **2026-12-11 — A rerun is not a redeploy.** Airflow 3 binds a DAG run to the DAG version it started
  with. Clearing tasks reruns the old code. To exercise new code, delete or avoid the run and trigger a
  new one. Check the `Dag Version(s)` column in the Runs tab. Procedure: BL-10.
- **2026-12-11 — One run per logical date.** Airflow 3 enforces a unique `(dag_id, logical_date)`.
  A second trigger for the same date returns `409 Conflict`; delete the existing run first, or trigger
  for a date that has no run.
- **2026-12-11 — Stages keyed by `run_id` cache.** `stage()` derives the branch from the run ID and
  returns the existing snapshot if that branch is still there, so clearing a partially failed run
  re-audits old data instead of restaging. A new run ID forces a fresh fetch.
- **2026-12-11 — Put side effects at the task boundary.** `reload_env` runs as `on_execute_callback`,
  not inside library functions, so libraries stay pure and tests behave the same under `unittest` and
  `pytest`.
- **2026-12-11 — Import only downward.** Source → rules → pipeline → orchestration. Never import between
  two pipeline modules, or one stack (for example Iceberg) leaks into an unrelated one. See the module
  table in `dags/wap_day2/README.md`.
- **2026-12-11 — Check and clean are one rule written twice.** Every audit check needs a matching
  cleaning rule, and every copy of the rule (DAG SQL, worksheet, Python) must agree, or a check fails for
  the wrong reason.
- **2026-12-11 — A known failure needs a marker and an ID.** `xfail`/`skip` with a `BL-n` reason, `strict=True`
  where the test will pass once fixed. A green suite plus a visible list beats a red suite people ignore.

## Done

### BL-10: The 2026-12-10 partition held uppercase `USD` — resolved 2026-12-13
- **Symptom:** snapshot `5097686403645810450` was written on DAG version v1, before the new
  `dedupe_and_clean()`, so its `currency_name` was `USD`. Cleaning writes `usd`.
- **Resolution:** no Airflow action was needed. `manual__2026-12-10T00:00:00+00:00` (DAG v2, started
  2026-12-12 00:19) was already the last writer to that partition, because it ran after the v1 manual
  run on 2026-12-11. Verified 2026-12-13 against the linked Iceberg table for
  `"date" = DATE '2026-12-10'`: `currency_name` is `usd`.
- **Why this closed without deleting a run:** the entry was written before the v2 run existed. The
  check-the-state-first step (one `SELECT`) replaced the delete-and-retrigger procedure entirely.
- **Procedure, kept for the next stale partition:** delete the run that holds the logical date, then
  trigger a new run with that date and no config. Never clear: Airflow 3 pins a run to the DAG version
  it started with, so a clear reruns the old code. BL-8 (the failed 2026-12-11 run) is the next
  candidate.
