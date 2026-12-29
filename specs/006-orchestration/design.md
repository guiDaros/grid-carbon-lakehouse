# 006 — Orchestration: Design

## Overview

`gridcarbon run hourly` takes the lake's lock, closes the runs a killed process left open and calls, one after the other, the same functions as the three `ingest` commands and `publish gold`, each with its own run id under one parent. `gridcarbon ops check-freshness` reads silver and compares each series with its SLA. `run hourly` ends by alerting to a Discord webhook. `D-n`, `FR-n`, `AC-n` and `OQ-n` refer to `requirements.md`.

## Components & files

| Path | Responsibility | PR |
|---|---|---|
| `src/gridcarbon/lock.py` | `run_lock`: OS file lock or blob lease with a renewal thread; `LockHeldError`, `LockLostError` | 1 |
| `src/gridcarbon/storage.py` | `lock_uri`, `local_path`, `azure_blob` | 1 |
| `src/gridcarbon/hourly.py` | `run_hourly`: reap, steps, parent row, stale threshold | 1 |
| `src/gridcarbon/ops.py` | `parent_run_id`, `abandoned`, `reap_stale_runs`, in-place upgrade | 1 |
| `src/gridcarbon/freshness.py` | SLAs, series, `evaluate`, `check_freshness`, `report` | 1 |
| `src/gridcarbon/run.py`, `sources/*/ingest.py`, `gold/publish.py` | Pass `parent_run_id` through | 1 |
| `src/gridcarbon/cli.py` | `run hourly`, `ops reap-stale-runs`, `ops check-freshness`, the lock and exit codes | 1 |
| `src/gridcarbon/logging.py` | `azure` loggers at `WARNING` | 1 |
| `src/gridcarbon/webhook.py` | One Discord message: retries, echo check, safe errors | 2 |
| `src/gridcarbon/alerts.py` | Observations, de-duplication, `ops/alerts`, message text | 2 |
| `src/gridcarbon/hourly.py`, `cli.py` | Call `alerts`; `ops send-test-alert`; count refusals | 2 |
| `src/gridcarbon/freshness.py` | The lead rule; new interchange and price values | 2 |
| `src/gridcarbon/config.py`, `storage.py`, `logging.py` | `alert_webhook_url`, the `alerts` ops table, redaction of webhook paths | 2 |
| `src/gridcarbon/alerts.py` | One message per reaped parent; grouped freshness messages (D-28, D-29) | 3 |
| `docker/airflow/Dockerfile`, `.dockerignore` | The image: Airflow's environment as shipped, `gridcarbon`'s in `/opt/gridcarbon` | 3 |
| `docker/airflow/init_lake.py`, `lake_report.py` | Run in the container: create the blob container; the demo's statuses and counts | 3 |
| `docker-compose.yml` | Azurite and Airflow; named volumes | 3 |
| `orchestration/airflow/dags/gridcarbon_hourly.py` | The DAG | 3 |
| `scripts/local_airflow.py`, `Makefile` | `up`, `down`, `demo`, `clean` | 3 |
| `src/gridcarbon/sources/transport.py`, `sources/entsoe/client.py` | Per-source retryable statuses; ENTSO-E adds 599 (D-40) | 3 |
| `src/gridcarbon/alerts.py` | Freshness checked, logged and recorded with or without a webhook (D-42) | 3 |

## Data contracts

`ops/pipeline_runs` gains `parent_run_id` (string, nullable), last. `status` gains `abandoned`, with `finished_at` set to the reap time and a fixed `error_summary`. The hourly run's row has `source = 'hourly'`, `command = 'run hourly'`, `mode = 'regular'`, empty `route_counts` and, when steps failed, their names in `error_summary`.

`<root>/ops/run.lock` is an empty file or blob. It is not a Delta table and is never deleted.

`check-freshness` prints `{checked_at, not_fresh, series: [{source, dataset, zone, latest_period_start_utc, lag_seconds, sla_seconds, status}]}`, `status` in `fresh`, `stale`, `no_data`. Each series also has `rule`: `max_lag`, or `min_lead` for day-ahead prices, where `sla_seconds` is the smallest lead and `lag_seconds` is negative.

`ops/alerts`, key `alert_key`, `MERGE` only:

| Column | Type | Meaning |
|---|---|---|
| `alert_key` | string | `step:<command>`, `freshness:<source>/<dataset>/<zone>`, `abandoned:<run_id>`, `lock_contention` |
| `kind` | string | `step_failed`, `freshness`, `abandoned_run`, `lock_contention` |
| `source`, `series` | string | What the message names |
| `status` | string | `pending`, `open`, `resolved` |
| `condition` | string | `failed`, `stale`, `no_data`, `abandoned`, `contended` |
| `run_id` | string | The run that last saw it |
| `lag_seconds` | long, null | Freshness only |
| `occurrences` | long | Contention only: refusals in a row |
| `opened_at`, `updated_at` | timestamp | |
| `last_sent_at`, `resolved_at` | timestamp, null | `last_sent_at` is the last delivered message of the open alert |
| `send_error` | string, null | Why the last send failed: status or exception class name |

## Flow

```
run hourly
  lock ── held ──> exit 3
  reap stale runs      (error: logged, counted as failed, go on)
  row "run hourly" = running
  ingest eia → ingest entsoe → ingest openmeteo → publish gold
       each: new run_id, parent_run_id; error: logged, next step
       before each: lock lost? no further step
  row "run hourly" = succeeded | failed ; release ; exit 0 | 1
```

A step that cannot read its settings gets its `failed` row from `run_hourly`; every other failure is recorded by the step itself, as when run alone. `KeyboardInterrupt` records the hourly run as failed and exits 130. A killed process (`SIGKILL`, a job timeout) records nothing: the lock frees itself (D-5) and the next run's reaper closes the rows once they are 2 h old.

## The lock

- **Local.** `flock(LOCK_EX | LOCK_NB)` or `msvcrt.locking(LK_NBLCK)` on an open descriptor. Held by the process, so there is nothing to expire and a killed holder blocks nobody.
- **`az://`.** `acquire_lease(60)`, then a daemon thread renews every 20 s with SDK retries off. The lock is lost if the service says the lease is gone (404, 409, 412) or if it would expire before the next attempt. Release failure is logged; the lease expires by itself.
- **No fencing** (D-6): Delta writes do not check the lease.

## Stale runs

The reaper relies on the lock: while it holds it, no other command can be running, so any other `running` row is dead. The threshold is only a margin, for a holder that lost its lease and is still finishing. An hourly ingest and publish take minutes (ENTSO-E about 160 to 190 s, publish about 9 s, `docs/sources.md`); 2 h is well above that. A long backfill cannot be reaped by mistake, because it holds the lock.

## Freshness SLAs

**Proposed, revisit after weeks of real runs** (D-18). Lag as defined in D-11.

| Series | Observed lag (`docs/sources.md`) | SLA | Margin |
|---|---|---|---|
| `eia/region_hourly` | about 1 h (2026-12-10) | **6 h** | 5 h: a few missed runs |
| `eia/fuel_type_hourly` | about 1.2 days, 29 to 31 h | **48 h** | about 17 h: looks like a daily batch, so the lag swings within a day (inference) |
| `eia/interchange_hourly` | about 2.2 days, 52 to 54 h | **60 h** (D-16) | about 6 h; 12 h under the re-pull window (OQ-1, OQ-2) |
| `entsoe/actual_load` | 55 min to 1 h 55 (2026-12-17) | **6 h** | 4 h |
| `entsoe/generation_by_type` | about 55 min | **6 h** | 5 h |
| `entsoe/day_ahead_price` | tomorrow already there at 16:37Z; about 11 h ahead just before publication (expected) | **lead of at least 6 h** (D-17) | about 5 h: a late publication |
| `openmeteo/weather_hourly` | about 1 h by construction: the watermark stops at run hour - 1 h | **3 h** | 2 h: one missed hourly run |

`check-freshness` reads with delta-rs (`max(period_start_utc)` by zone), so it needs no DuckDB extension and no network locally.

## Alerts

```
run hourly, after the parent row is final (not after an interrupt or a lost lock)
  freshness check, one "series freshness" log line per series (always, D-42)
  observations: each step (failed or not) · each series (freshness check, itself a step)
                · rows abandoned in the last 24 h · contention: none
  no webhook URL: only the freshness observations; nothing is sent, and a row is written
                  when it is new or its status or condition changes
  for each key, against ops/alerts:
    active, not open            -> "ALERT"
    active, open, 24 h elapsed  -> "STILL OPEN"
    active, open                -> nothing, no commit
    cleared, was delivered      -> "RESOLVED"
    cleared, never delivered    -> resolved silently
  one MERGE of the changed rows

run hourly refused (exit 3): count + 1; at 3, "ALERT"
```

A message is one line, `[gridcarbon] ALERT | source: hourly | series: run hourly | status: abandoned | run: <run_id> | +2 child runs` (the last part only for a reaped parent, D-28). Freshness is the exception (D-29): all series due under one heading go in one message,

```
[gridcarbon] ALERT | freshness | 2 series | run: <run_id>
source: eia | series: interchange_hourly/CISO | status: stale | lag: 61.2 h
source: eia | series: interchange_hourly/ERCO | status: stale | lag: 60.4 h
```

cut to 2000 characters with a last line `+N more` (`lead:` replaces `lag:` when negative). If it is not delivered, every series in it stays untold. It is posted as `content` with `allowed_mentions` empty.

The send comes before the write, so a killed process repeats a message instead of losing it. Every function is best effort: it logs a class name and returns. The caller holds the run lock, except for the refused run (D-22); both write the key `lock_contention` by `MERGE`, so a simultaneous write conflicts and is retried.

`webhook.py` shares the source transport's retry constants, not its client: that one sends GETs with a key in the query string, and here the URL itself is the secret.

## Local Airflow

```
compose:  azurite (blob, volume)  <──  airflow (standalone, SQLite, UI 127.0.0.1:8080)
                                         Airflow's environment: the image's, unchanged
                                         /opt/gridcarbon: uv sync --locked --no-dev
DAG gridcarbon_hourly ── BashOperator ── gridcarbon run hourly   exit 0 ok · 3 skipped · else failed
make demo: up → pause → backfill 3 sources (72 h) → trigger, unpause, wait, pause
           → task state → check-freshness → statuses and gold counts
```

- **Keys** come from the shell through `environment:`; Compose gets an empty env file. They are visible to `docker inspect` on this machine.
- **Azurite from a container.** delta-rs and the Azure SDK use the connection string's `BlobEndpoint` (`http://azurite:10000/...`). DuckDB's delta reader takes `devstoreaccount1` to be the emulator on `127.0.0.1` and ignores it; `AZURITE_BLOB_STORAGE_URL` sets it. Host-side tests never saw this.
- **DuckDB extensions** (`delta`, `azure`, `icu`) are installed into the image at `docker build`, for the DuckDB of `uv.lock` (D-41). `icu` is linked into the package statically, yet `duckdb.connect(config={"TimeZone": "UTC"})` in `gold/publish.py` autoloads the repository's copy: without it in the image, a publish with no internet failed (DuckDB 2.0.1, seen 2026-12-29). The extension files are those the repository serves for that version; their digests are not pinned.
- **Timeout.** At 50 minutes Airflow ends the command; its rows stay `running` until the reaper closes them, and the lease frees itself within 60 s.
- **Exit 4** is only `check-freshness`'s: `run hourly` succeeds with stale series (D-36).

## Idempotency & reprocessing

The steps are the existing commands (NFR-1). A second reap finds nothing and adds no commit. `check-freshness` writes nothing. An alert that is not due adds no commit to `ops/alerts`. Rerunning `run hourly` after a failure is the recovery.

## Trade-offs

| Option | Pros | Cons | Decision |
|---|---|---|---|
| OS lock vs. lock file created with `O_EXCL` and an expiry | Freed at once when the process dies; no clock, no heartbeat | Local filesystems only | OS lock |
| Blob lease vs. a Delta lock row | Expiry is the service's; atomic | Azure SDK at runtime (D-14) | Blob lease |
| Reaper under the lock vs. reading the holder's id | No race; no holder metadata to keep | `reap-stale-runs` by hand is refused while a run is going | Under the lock |
| `parent_run_id` column vs. `<parent>:<source>` run ids | Plain to query | Upgrades existing tables | Column |
| Steps in one process vs. subprocesses | No parsing of exit codes; shared logging | A crashed interpreter takes the remaining steps with it (the reaper covers the rows) | One process |
| Alert state in a Delta table vs. a file beside the lock | As other ops metadata (ADR-0010); queryable | A commit per change; a table for a few rows | Delta |
| State per alert key vs. one digest message per run | Repeat and recovery per condition | A new or dead lake sends up to 20+ messages at once | Per key |
| Sequential vs. parallel ingests | Simple; one writer at a time | The run is as long as their sum (about 3 min) | Sequential |

## Testing strategy

PR3: Airflow is not a dependency, so `test_dag.py` reads the DAG with `ast` and `test_local_airflow.py` covers the script without Docker; the image, the DAG import and the demo are checked by hand (`tasks.md`). CI builds no image.

Unit: the local lock, two processes and a killed one (`tests/tools/hold_lock.py`); `run_hourly` with replaced steps, and with the real ones on an empty lake, where no ingest gets as far as a request; reaper and upgrade; freshness on silver written by the real writers. Integration (Azurite): the lease (refusal, expiry after a kill, renewal, broken lease), and `run hourly`, reaper and freshness on local and `az://` lakes. Two lease tests wait about 15 s, the shortest lease Azure grants. Alerts: respx with a made-up webhook URL (each kind, repeat window, resolution, 429, exhausted 5xx, echoes, unset URL); `ops/alerts` also on Azurite. Not tested: ADLS; a real hourly run against the sources in which every step succeeds.

## Related ADRs
- ADR-0003 (note of 2026-12-28), ADR-0005, ADR-0009, ADR-0010, ADR-0011, ADR-0014 (the lock).
