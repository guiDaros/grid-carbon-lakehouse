# 006 — Orchestration: Requirements

## 1. Goal and scope

Run the pipeline every hour without anyone watching it: one command that ingests the three sources and publishes gold, safe against overlap and against killed processes, and able to say which series have stopped arriving. Production scheduling is Azure Container Apps Jobs, without Airflow (ADR-0003), so every behaviour is a `gridcarbon` command; Airflow and the cloud cron only call them.

**In scope**
- PR1: `gridcarbon run hourly`, a single-flight lock for every writing command, `gridcarbon ops reap-stale-runs`, `gridcarbon ops check-freshness`.
- PR2: Discord webhook alerts, with de-duplication state under `ops/`.
- PR3: Airflow 3 locally (its own image), one hourly DAG, `make up` / `make demo`.

**Out of scope**
- Astronomer Cosmos (D-1).
- Azure resources, the Container Apps Job itself, ADLS and its credentials (OQ-6).
- An audited coverage override (ADR-0005, "Revisit when") and `ops.dq_results` (005 OQ-6): see OQ-7.
- A re-pull window per route (002 OQ-20, OQ-1).
- Catching up missed hours beyond what a regular run already re-pulls (002 D-29).

**Known limitations**
- A regular run needs watermarks, so on an empty lake `run hourly` fails until each source has been backfilled once.
- The lock does not fence: a holder that loses its lease finishes the step it is in (D-6).
- Freshness is per zone: one fuel type, neighbour or production type that stops is hidden by the others (D-11).
- Only `run hourly` checks freshness for alerts; `check-freshness` by hand reports and alerts nothing.
- Alerts are sent by the pipeline itself: if the scheduled job stops running, nothing says so.
- A condition that clears and returns between runs is alerted again at once; there is no damping.
- Writers that do not go through the CLI (tests, a script calling the library) take no lock.

## 2. Decisions

"Human, 2026-12-28" was stated by the human, in the request for this spec or for PR2. "Proposed" was drafted by Claude Code and is not confirmed.

| # | Topic | Decision | Basis |
|---|---|---|---|
| D-1 | No Cosmos | Astronomer Cosmos is dropped. `publish gold` runs the whole `dbt build` as a quality gate; one Airflow task per model would bypass it. Noted in ADR-0003. | Human, 2026-12-28 |
| D-2 | Thin orchestration | All orchestration behaviour is in `gridcarbon` commands. | Human, 2026-12-28; ADR-0003 |
| D-3 | `run hourly` | Regular-run ingest of `eia`, `entsoe`, `openmeteo`, one after the other, then `publish gold` with whatever silver holds. A failed step does not stop the others. Exit non-zero if any failed. One `pipeline_runs` row per step and one for the hourly run, linked by a parent run id. | Human, 2026-12-28 |
| D-4 | What locks | `run hourly`, every `ingest`, `publish gold` and `ops reap-stale-runs` take one lock per lake. A second process fails at once with its own exit code. `ops check-freshness` and `check-credentials` write nothing and take none. | Human, 2026-12-28; the last two commands: Proposed |
| D-5 | Lock mechanics | Local: an OS lock on `<root>/ops/run.lock` (`flock`, `msvcrt.locking`), freed by the kernel when the process ends, so no timeout. `az://`: a lease on the blob of the same path, **60 s**, renewed every **20 s**, so a killed holder blocks for at most 60 s. | Mechanisms: human, 2026-12-28. OS lock and the durations: Proposed |
| D-6 | Lost lease | If the lease is lost, the running step finishes, no further step starts and the command exits 1. Overlap is tolerable: silver, gold and watermarks are `MERGE`s and bronze is append-only. | Proposed |
| D-7 | Exit codes | 0 success, 1 failure, 2 usage, 130 interrupted, **3** lock held, **4** not fresh. | Proposed |
| D-8 | Parent run id | A nullable `parent_run_id` column in `ops.pipeline_runs`, added in place to an existing table. | Link: human. Column: Proposed |
| D-9 | Stale runs | A row left `running` past the threshold becomes `abandoned`. The reaper runs only while holding the lock, so it cannot touch a live run. `run hourly` calls it first; its failure does not stop the ingestion but fails the run. | Behaviour: human, 2026-12-28. Lock and failure rule: Proposed |
| D-10 | Stale threshold | 2 hours, `--older-than-minutes` to change it. | Proposed |
| D-11 | Freshness series | (source, dataset, zone); for EIA the respondent, `fromba` for interchange. Lag = check time minus the newest realised `period_start_utc`; forecasts and null values do not count. An expected series with nothing is `no_data`. | Human, 2026-12-28; details: Proposed |
| D-12 | SLAs | The values of `design.md`, "Freshness SLAs", as code constants. A lag equal to the SLA passes. Amended 2026-12-28: D-16 to D-18. | Boundary and source: human. Values: **Proposed** |
| D-13 | Weather freshness | The newest hour counted is the earlier of the newest ended hour in silver and the coverage watermark. Silver holds forecasts 48 h ahead, which alone would look fresh for two days after ingestion stopped. | Proposed |
| D-14 | Dependency | `azure-storage-blob` moves from the dev group to the runtime dependencies, for the lease. Same version and lock entry; no new package in `uv.lock`. | "Use the Azure SDK already present": human. The move: Proposed |
| D-15 | PR plan | PR1 spec, `run hourly`, lock, reaper, freshness; PR2 alerts; PR3 Airflow. | Human, 2026-12-28 |
| D-16 | EIA interchange SLA | 60 h, not 72 h, so that it fires while the data is still inside the 72 h re-pull. It is also the trigger for 002 OQ-20. | Human, 2026-12-28 |
| D-17 | Day-ahead price | A lead rule: the newest price period must start at least 6 h after the check time. Just before the daily publication it is normally about 11 h ahead. | Human, 2026-12-28 |
| D-18 | Status of the SLAs | All of them: **Proposed, revisit after weeks of real runs.** | Human, 2026-12-28 |
| D-19 | Alert kinds and message | A failed step of `run hourly`; a series not fresh (`run hourly` runs the check at its end); a run reaped as `abandoned`; repeated lock contention. A Discord webhook, one message per alert, holding source, series, status, lag and run id: no secret and no data value (003 D-27). `ops send-test-alert` sends one test message. Without `GRIDCARBON_ALERT_WEBHOOK_URL`, alerting is skipped with one warning and nothing fails. | Human, 2026-12-28 |
| D-20 | Repeat window | While a condition lasts it is sent again every **24 h**. | Window N: human asked for a proposal. Value: Proposed |
| D-21 | Alert state | `ops/alerts`, one row per alert key, `open` or `resolved` (`pending` below the contention threshold). Send on open, repeat by D-20, one "resolved" message when it clears; none if the alert was never delivered. Written by `MERGE`. | Table, open/resolved, messages: human. Details: Proposed |
| D-22 | Lock contention | **3** refused `run hourly` in a row, with no `run hourly` getting the lock between them. Manual commands that are refused do not count. A refused `run hourly` writes its count to `ops/alerts` and may send, **without the lock**: an exception to FR-2 and AC-1, which otherwise hold. With no webhook URL it writes nothing. | "e.g. 3 consecutive exit-3 runs": human. Rest: Proposed |
| D-23 | Abandoned runs | An event, not a condition: one message per reaped row (a killed hourly run has usually two: its own and a step's), never repeated once delivered, never "resolved". Rows reaped in the last 24 h are considered. | Proposed |
| D-24 | Delivery failures | Retries as in the source transport (429 and 5xx, connection errors, 5 attempts, `Retry-After` capped at 60 s). No redirects. A failure is logged and stored in `send_error`, the message is tried again by the next run, and it never changes the outcome of a command (except `send-test-alert`, which exits 1). After one failure the rest of that run's messages are left for the next. Delivery is at least once. | Retry on 429/5xx, not failing the step, record: human. Rest: Proposed |
| D-25 | Who alerts | `run hourly` (all kinds) and `ops reap-stale-runs` (abandoned). Ingest, publish and `check-freshness` by hand do not. A run stopped by an interrupt or a lost lock sends nothing; the next one does. | Proposed |
| D-26 | Lock ADR | The lock is recorded in ADR-0014. | Human, 2026-12-28 |

## 3. Functional requirements

PR1:
- FR-1: `run hourly` shall follow D-3, each ingest a regular run.
- FR-2: Every command of D-4 shall hold the lake's lock while it writes, and exit 3 without writing anything if it is held.
- FR-3: The lock shall follow D-5 and D-6.
- FR-4: Each step of `run hourly` shall have its own `run_id` and `pipeline_runs` row with the hourly run's id as `parent_run_id`, also when it fails before it starts (a missing key).
- FR-5: `ops reap-stale-runs` shall follow D-9 and D-10 and create no table.
- FR-6: `ops check-freshness` shall follow D-11 to D-13, print one JSON document on stdout and exit 0 or 4. It shall write nothing.

PR2:
- FR-7: The system shall send the alerts of D-19, D-22 and D-23 to the Discord webhook, from the commands of D-25, and offer `gridcarbon ops send-test-alert`. An alert shall never change the outcome of the command it reports on.
- FR-8: `ops/alerts` shall de-duplicate as in D-20 and D-21.
- FR-9: The webhook URL (`GRIDCARBON_ALERT_WEBHOOK_URL`) is a secret: no log line, error or row holds it or its token, every response is searched for both (raw, URL-encoded, base64), and redirects are not followed.

PR3 (detailed before it starts, OQ-5):
- FR-10: Airflow 3 shall run locally in its own image; `apache-airflow` shall not be a dependency of `gridcarbon`.
- FR-11: One hourly DAG with `max_active_runs=1` shall call the CLI and hold no logic.
- FR-12: `make up` and `make demo` shall start it and show a run.

## 4. Non-functional requirements

- NFR-1 (idempotency): Running the steps again over unchanged sources shall add no commit to silver or gold (specs 002 to 005). `pipeline_runs` and bronze grow.
- NFR-2 (single writer): Only delta-rs writes Delta (ADR-0009). The lock is not a Delta table.
- NFR-3 (secrets): No key, connection string, URL or exception text in a log line or a row. The Azure SDK's request logging is off below `WARNING`.
- NFR-4 (logs): Every line is JSON with `run_id` and `source`; a step's lines carry `parent_run_id`.
- NFR-5 (platforms): Windows and Linux.
- NFR-6 (dependencies): Nothing new beyond D-14.

## 5. Acceptance criteria

- [x] AC-1 (FR-2): Given a held lock, when any command of D-4 runs, then it exits 3 and writes nothing.
- [x] AC-2 (FR-2, FR-3): Given a holder in another process, local and `az://`, then a second is refused at once.
- [x] AC-3 (FR-3): Given a killed holder, then a local lock is free at once and a lease within its duration.
- [x] AC-4 (FR-3, D-6): Given a command longer than the lease, then the lease is renewed; given a broken lease, then the lock reports lost and no further step starts.
- [x] AC-5 (FR-1): Given any one step failing, then the others run in order and the command exits 1.
- [x] AC-6 (FR-4): Given an hourly run, then there is one row per step and one for the run, linked, also for a step without its key.
- [x] AC-7 (FR-1): Given an interrupt, then no further step runs and the run is recorded as `failed`.
- [x] AC-8 (NFR-3, NFR-4): Given a failing step, then logs are JSON without keys or exception text.
- [x] AC-9 (FR-5): Given stale, recent, finished and own rows, then only the stale ones become `abandoned`, and a second reap adds no commit.
- [x] AC-10 (D-8): Given a `pipeline_runs` table from before this spec, then it is upgraded in place with protocol 1/2.
- [x] AC-11 (FR-6, D-12): Given a lag exactly at the SLA, then `fresh`; just over, `stale`.
- [x] AC-12 (FR-6, D-11, D-13): Given forecasts, null values or stored weather forecasts, then they do not make a series fresh.
- [x] AC-13 (FR-6): Given a series without data, then it is reported; the check adds no commit.
- [x] AC-14 (FR-6): Given the check, then JSON on stdout and exit 0, 4 or 1.
- [ ] AC-15 (FR-7, FR-8, PR2): Given the same failure twice, then one alert.
- [ ] AC-16 (FR-9, PR2): Given any alert path, then the webhook URL is in no log, table or error.
- [ ] AC-17 (FR-10, FR-11, PR3): Given the DAG, then it imports, calls only the CLI and allows one active run.
- [ ] AC-18 (FR-12, PR3): Given `make demo`, then a run succeeds and is recorded (manual check).
- [ ] AC-19 (FR-8, D-20, D-21, PR2): Given an open alert, then nothing is sent or committed until 24 h have passed; given that it clears, then one "resolved" message.
- [ ] AC-20 (FR-7, D-19, D-22, D-23, PR2): Given each alert kind, then it is sent; contention at the third refusal and not before.
- [ ] AC-21 (FR-7, D-24, PR2): Given 429 then success, or a webhook that stays down, then the message is retried or recorded, and the command's outcome is unchanged.
- [ ] AC-22 (FR-7, D-19, PR2): Given no webhook URL, then one warning, no state and no failure.
- [ ] AC-23 (FR-7, PR2): Given `ops send-test-alert` against the real webhook, then it exits 0 (manual check).

## 6. Open questions

- **OQ-1 (002 OQ-20: a re-pull window per route?): still open.** The SLAs do not answer it: there is one lag observation per EIA route. The trigger is now the interchange SLA of 60 h (D-16): an alert on it means data is 12 h from leaving the 72 h re-pull, and a window per route must then be decided. Observed about 2.2 days (52 to 54 h).
- **OQ-2:** Are the SLAs right? They rest on one observation per source (`docs/sources.md`), none over a weekend. To confirm with the lags `check-freshness` reports once runs are scheduled. Interchange is the closest to its limit: if it is published once a day, as fuel types seem to be, its lag swings within the day and may cross 60 h daily (not measured).
- **OQ-3:** Answered 2026-12-28 by the lead rule (D-17).
- **OQ-4:** Answered 2026-12-28 by D-19 to D-25.
- **OQ-5 (PR3):** How the Airflow image calls the CLI and reaches the lake.
- **OQ-6:** The lock on ADLS: the lease needs the production identity (ADR-0013). Only the Azurite connection string exists today, as for delta-rs.
- **OQ-7:** Do the audited coverage override (ADR-0005) and `ops.dq_results` (005 OQ-6), both deferred to "orchestration", belong in this spec? Not in the PR plan.
- **OQ-8:** Closed 2026-12-28: ADR-0014 (D-26).
- **OQ-9:** A dead scheduler is silent (no alert comes from a job that does not run). A dead-man check outside the pipeline belongs with the production deployment.

**Blocks PR2:** nothing. D-20 and D-22 to D-25 need confirmation before merge.
