# Study notes: what the stock-price WAP homework was really teaching

Reference notes, not a submission. `SUBMISSION.md` says what was built; this says
why it was worth building and what to keep.

---

## 1. What the assignment was actually testing

The brief asks for "a second DAG that fetches prices and publishes them". That is
the surface. Underneath, the instructor was testing five separate competencies
that happen to be expressible in one pipeline:

| Competency | Where it shows up in the brief |
|---|---|
| **Data-aware orchestration** — Airflow 3 assets replace cross-DAG sensors and `TriggerDagRunOperator` | "a successful publish emits an Asset event carrying date, target, snapshot_id" |
| **Contract design** — the producer states exactly what the consumer may rely on, and nothing more | the three-field `extra`, and "fail when metadata is missing" |
| **Point-in-time correctness** — read the snapshot that was published, not "the latest" | "read the universe from the event's snapshot" |
| **Write-audit-publish** — stage, validate, publish atomically, prove idempotence | "publish only after the audit passes", "replay must be identical" |
| **Source realism** — providers are late, incomplete, duplicated, and ambiguous | "count what you could not match", "handle closures" |

The exam question behind all of it is one sentence: *can you make a pipeline that
a colleague can trust at 3 a.m. without asking you anything?*

---

## 2. Why the instructions were written the way they were

Each constraint in the brief is a teaching device. Reading them as arbitrary
requirements misses the point; reading them as *distrust of the easy version* is
right.

- **"One grouped request per date, not per symbol."** Forces you to think about
  call volume and cost before writing a loop. A per-symbol fan-out over 13,000
  tickers is a rate-limit incident waiting to happen; the grouped endpoint is the
  difference between one request and thirteen thousand.
- **"Log counts you can explain."** `eligible / returned / matched / missing /
  ambiguous` is not decoration — it is the only way to tell "the feed changed"
  from "my join broke". A pipeline that reports only `success` is a pipeline that
  hides its own failure modes.
- **"Never fall back to today or the latest snapshot."** Fallbacks feel
  helpful and are the most common source of silently wrong data. The brief
  forces the opposite instinct: refuse, and name what is missing.
- **"Every audit check needs a rationale."** Blocks cargo-culting. A check you
  cannot justify is a check that will be deleted by the next engineer — or worse,
  kept forever while nobody remembers what it protects.
- **"Use an isolated target or an automated test" for failure demos.** An
  acknowledgement that you cannot break production to prove a point, and that a
  tested failure path is worth more than a heroic live demo.
- **Six verification checks.** The rubric is really saying: *claims are cheap;
  show the number.* Every check is something you could paste into an incident
  review.

---

## 3. Key points, with why each matters in real work

### The asset event is a contract, not a notification

The producer emits `{date, target, snapshot_id}` and nothing else. Small on
purpose: an event you cannot validate is an event you cannot trust. Validating it
in the consumer (and failing on a missing field) is what turns a notification into
an interface.

**Real world:** the moment a second team consumes the event, the fields become an
API you cannot change casually. Keep it small and typed early.

### Airflow groups events; your code must still decide

Several upstream publishes can land inside one consumer run, so "the newest
event" is not the same as "the events that arrived". Resolving **one item per
distinct date, latest timestamp wins** is what makes a grouped run deterministic.
A consumer that just reads `dag_run.conf` or "the last event" is correct only
until the first time two publishes coincide.

### Pin the version, not the name

`AT (VERSION => snapshot_id)` versus `main` is the difference between reproducible
and merely current. `main` moves; a snapshot doesn't. In a warehouse, "latest" is
a time-dependent query — two runs of the same code on different days produce
different answers, and no one can reproduce last month's report.

**Real world:** this is the same reason dimensional models use effective dates
and why "as-of" joins exist.

### Staging is what makes retries safe

`CREATE OR REPLACE TRANSIENT TABLE ..._<run_id>_<date>` gives every attempt its
own candidate. A retry rebuilds it; the published table is untouched until
publish. The alternative — writing straight into the target — means a failure
leaves a half-written partition and every retry has to reason about what state it
inherits.

### Publish is one transaction, verified from inside

Delete the date, insert from the stage, **re-measure row count and fingerprint**,
then commit or roll back. The re-measurement is the important part: it proves that
what is about to become visible is exactly what the audit approved. Without it,
you are trusting that nothing changed between two tasks — which is true until it
isn't.

DDL stays outside the transaction because Snowflake commits implicitly on DDL.
Knowing that boundary matters more than knowing the syntax.

### Fingerprints make "identical" provable

`HASH_AGG` over business columns only, deliberately excluding `ingested_at`:
a replay rewrites the rows and gets a fresh timestamp, yet the fingerprint is
unchanged. That is the difference between "it looks the same" and "the data is
the same".

**Real world:** the same trick verifies migrations, backfills, and "did that
reprocessing change anything?" questions without diffing millions of rows.

### Data quality is a threshold with a stated reason

Two thresholds, both justified rather than invented:

- **Day-over-day: block below 90% of the previous published date.** The universe
  moves ~0.03% between sessions (46,662–46,674 rows), so a 10% drop is a fault,
  while a 1% drop is Tuesday. Skipped when there is no baseline — a first publish
  cannot be judged against nothing.
- **Ambiguity: block above 0.5% of eligible symbols.** One conflicting symbol is
  a source quirk worth naming; thousands mean the extract is broken. The
  allowance never falls below one symbol, so a small universe is not held to a
  stricter rule than a large one.

An all-or-nothing audit fails on the first dirty row and gets disabled within a
month. A threshold with a written rationale survives contact with reality.

### Distinguish the three failure kinds

| Kind | Example | Right response |
|---|---|---|
| Transient | HTTP 429/5xx, Iceberg metadata lag (004580) | bounded retry with backoff |
| Terminal | 401/403, malformed payload, missing event fields | fail immediately, name the cause |
| Expected absence | market closure, eligible ticker with no bar | recorded and counted, never an error |

Conflating them is what produces pipelines that hammer a dead API, or that treat
an outage as a holiday and publish nothing.

### Correct-but-partial, stated, beats silently complete

Two symbols (`TPC`, `BCPC`) arrived twice with different values on 2026-12-11.
Neither can be preferred on evidence, so both are excluded, named in the log, and
counted — and the audit gates the *rate* so a systemic collapse still blocks.
634 eligible tickers had no bar (warrants, units, rights, preferreds the grouped
endpoint doesn't return) and are reported as `missing`.

**Real world:** this is the honest shape of production data work. The failure
mode to fear is not "we published 12,635 of 13,271"; it is "we published 12,635
and said 13,271".

---

## 4. What the seven failed runs taught (the part no brief states)

Every failure was a defect offline tests could not catch. That is the lesson.

| Failure | Class of bug | What to keep |
|---|---|---|
| `IF NOT EXISTS` rejected on `CREATE CORTEX SEARCH SERVICE` | docs ≠ your account | trust the engine over the documentation when they disagree |
| `invalid identifier E.TEXT_SHA256` | statement ordering | DDL that creates a column must run before the query that reads it |
| `PARSE_JSON` in a `VALUES` clause | SQL validity | only literals in `VALUES`; use `INSERT … SELECT` when you need functions |
| `Python data type [object]` (252011) | parameter binding | a sentinel leaked into the param tuple; assert every value is bindable |
| `Object … does not exist` on a mixed-case stage table | identifier case | create quoted, reference quoted — unquoted folds to upper case |
| Silent `not written: ProgrammingError` | swallowed exception | a recording side effect must fail loudly, or it will lie quietly |
| Rounded snapshot ID `…333000` | JSON in the browser | JS loses integers above 2^53; never copy IDs from rendered JSON |

Two habits fall out of this table:

1. **Print the statement that failed.** A traceback names the line; it does not
   name the SQL. One `print(f"failed SQL: {sql}")` turns a ten-minute guess into
   a ten-second read.
2. **Keep a worksheet open.** Pasting the statement into Snowflake with literals
   separates "my SQL is wrong" from "my parameters are wrong" faster than any
   amount of re-running the DAG.

### Version numbers do not mean what they look like

Airflow writes a new `DagVersion` only when the **serialized** DAG changes
(`serialized_dag.py`, hash comparison) — that is, when the *structure* changes.
Function bodies take effect at execution time because the task imports the module
from disk. So a body-only fix runs immediately at the same version, while a
renamed task or changed dependency needs a new version and can hit the pinning
trap. Both facts matter; confusing them wastes an afternoon.

---

## 5. How this maps to what teams actually ask for

| The homework asks | The interview/on-call version of the question |
|---|---|
| Why one grouped request? | "How do you stop a pipeline from becoming a rate-limit incident?" |
| Why read the event's snapshot? | "How do you make last quarter's report reproducible?" |
| Why stage before publish? | "What does a failed run leave behind, and can you retry it?" |
| Why a fingerprint? | "How do you prove a backfill didn't change the numbers?" |
| Why a threshold with a rationale? | "Which alert would you actually keep after three months?" |
| Why count the missing? | "How would you know your pipeline is wrong before the business does?" |
| Why fail on a missing event field? | "What happens the first time an upstream team changes their payload?" |

If you can answer those seven in two sentences each, the homework did its job.

---

## 6. If you remember only three things from today, remember this

1. **Publish only what you measured, atomically.** Stage the candidate, audit it,
   then in one transaction delete → insert → re-measure count and fingerprint →
   commit or roll back. A partition is never half-written, and "the replay was
   identical" becomes a number, not an opinion.

2. **Consume a pinned snapshot through a small, validated contract.** The event
   carries exactly `date`, `target`, `snapshot_id`; the consumer reads that
   snapshot, never `main`, never today — and fails loudly when a field is missing.
   Latest is not a version; it is a time-dependent query.

3. **Data quality is a threshold with a stated reason, and every exclusion is
   counted.** Retry the transient, fail fast on the terminal, record the expected
   absence, quarantine the ambiguous — and state the rate at which each becomes a
   fault. A pipeline that reports only "success" is hiding the one thing you need
   to know.
