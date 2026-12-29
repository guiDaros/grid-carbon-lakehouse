# 006 — Orchestration: Tasks

## PR grouping

| PR | Tasks | Notes |
|---|---|---|
| PR1 | Spec + T1 to T5 | `run hourly`, lock, reaper, freshness |
| PR2 | T6 to T8 | Discord webhook alerts, de-duplication state in `ops`, URL treated as a secret |
| PR3 | T9 to T12 | Grouped alert messages; Airflow 3 local (separate image), one hourly DAG, `make up` / `make demo`, demo run, docs |

> Implement one task at a time. Each task leaves CI green and includes its tests.
> Tick the box and add the commit hash when done.
> **Evidence** is what is shown when the task is reported done.

### PR1
- [x] T1 [234f3d3]: run lock, local and blob lease; every writing command takes it; exit 3; `azure-storage-blob` to the runtime dependencies. — FR-2, FR-3, AC-1 to AC-4, D-14. Evidence: `test_lock.py`, `test_lock_azurite.py`, `test_cli_ops.py` (exit 3 for the six commands).
- [x] T2 [234f3d3]: `parent_run_id` with in-place upgrade, `reap_stale_runs`, `ops reap-stale-runs`. — FR-5, AC-9, AC-10. Evidence: `test_reaper.py`.
- [x] T3 [234f3d3]: `run hourly`. — FR-1, FR-4, AC-5 to AC-8. Evidence: `test_hourly.py`, `test_orchestration_e2e.py` (local and Azurite).
- [x] T4 [234f3d3]: `ops check-freshness` and the SLAs. — FR-6, AC-11 to AC-14. Evidence: `test_freshness.py`, `test_cli_ops.py`, `test_orchestration_e2e.py`. The SLA values are still Proposed.
- [x] T5 [234f3d3]: docs: ADR-0003 note (asked for), `docs/design-doc.md`, `docs/runbook.md`, `README.md`, `CLAUDE.md` "Commands". Evidence: the diff of those files.

### PR2
- [x] T6 [a0320af]: detail FR-7 to FR-9, answer OQ-4; SLA decisions D-16 to D-18; ADR-0014. Evidence: the diff of `requirements.md`, `design.md`, `docs/adr/`; `test_freshness.py` (lead rule, 60 h).
- [x] T7 [a0320af]: alert state under `ops/`, de-duplication, the four kinds. — AC-15, AC-19, AC-20. Evidence: `test_alerts.py`, `test_alerts_state.py`.
- [x] T8 [a0320af]: webhook sender, the URL as a secret, `ops send-test-alert`. — AC-16, AC-21 to AC-23. Evidence: `test_alerts.py`; the real test message (below).

### PR3
- [x] T9 [pending commit]: one `abandoned` message per parent; grouped freshness messages; D-27 note in ADR-0014. — D-27 to D-29, AC-24. Evidence: `test_alerts.py`.
- [x] T10 [pending commit]: Airflow image (two environments) and Compose service; answer OQ-5. — FR-10, D-32 to D-34, D-37. Evidence: image build, `uv.lock` unchanged.
- [x] T11 [pending commit]: hourly DAG, `scripts/local_airflow.py`, `make up` / `down` / `demo`. — FR-11, FR-12, AC-17, AC-25. Evidence: `test_dag.py`, `test_local_airflow.py`, `list-import-errors` in the image.
- [x] T12 [pending commit]: demo run and docs. — AC-18 (manual). Evidence: demo run 3 below; the diff of `README.md`, `docs/runbook.md`, `docs/design-doc.md`, `CLAUDE.md`.
- [x] T13 [pending commit]: the decisions of 2026-12-29: ENTSO-E retries 599; freshness always checked, logged and recorded; DuckDB extensions in the image; `clean`. — D-40 to D-45, AC-26 to AC-29. Evidence: `test_entsoe_client.py`, `test_transport.py`, `test_alerts.py`, `test_local_airflow.py`; the offline publish below.

## Acceptance criteria status, PR1 (2026-12-28)

AC-1 to AC-14 have passing tests; AC-15 to AC-18 belong to PR2 and PR3. Windows and Linux (WSL), locally: 1851 unit and 214 integration tests passed. CI has not run. The sources were not called, and nothing here says anything about ADLS.

| AC | Evidence |
|---|---|
| AC-1 | `test_cli_ops.py` |
| AC-2 | `test_lock.py` (second process), `test_lock_azurite.py` (killed-holder test) |
| AC-3 | `test_lock.py`, `test_lock_azurite.py` |
| AC-4 | `test_lock_azurite.py` (renewal, broken lease), `test_hourly.py` (no step after a lost lock) |
| AC-5, AC-7, AC-8 | `test_hourly.py` |
| AC-6 | `test_hourly.py`, `test_orchestration_e2e.py` |
| AC-9, AC-10 | `test_reaper.py` |
| AC-11 to AC-13 | `test_freshness.py` |
| AC-14 | `test_cli_ops.py` |

## Acceptance criteria status, PR2 (2026-12-28)

Windows and Linux (WSL), locally: 1893 unit and 217 integration tests passed. CI has not run.

| AC | Evidence (`test_alerts.py` unless said) |
|---|---|
| AC-15 | `test_a_failed_step_is_sent_once_then_after_the_window_then_resolved` |
| AC-16 | `test_a_response_that_holds_the_url_is_a_failure_without_retry`, `test_a_failed_send_is_recorded_and_tried_again_by_the_next_run`, `test_a_malformed_url_fails_the_send_without_being_quoted` |
| AC-19 | as AC-15, and `test_a_resolution_not_delivered_is_tried_again` |
| AC-20 | the failed step, stale series, abandoned run and contention tests; `test_alerts_state.py` (local and Azurite) |
| AC-21 | `test_429_then_success_waits_as_asked`, `test_run_hourly_alerts_without_its_outcome_depending_on_delivery` |
| AC-22 | `test_without_a_url_alerting_warns_once_and_touches_nothing` |
| AC-23 | manual: `ops send-test-alert` run once on 2026-12-28 against the real webhook, exit 0, log free of the URL and token. Arrival confirmed by the human: 2026-12-28 22:28 (UTC-3), run id `c156f9cc4c514e9dbeab5b0c605bb709` (D-44). |

## Acceptance criteria status, PR3 (2026-12-29)

Windows and Linux (WSL), locally: 1926 unit and 217 integration tests passed; `ruff`, `mypy`, pre-commit on the changed files and gitleaks on the changed and new files clean. CI has not run.

| AC | Evidence |
|---|---|
| AC-17 | `test_dag.py`; in the image `list-import-errors` reported none (2026-12-28), and the DAG ran |
| AC-18 | Manual: demo run 3 below |
| AC-24 | `test_alerts.py` (parent and children, grouping, the 2000-character cut, a failed grouped send) |
| AC-25 | `test_dag.py`; the image import above |
| AC-26 | `test_entsoe_client.py` (`test_599_then_200_succeeds`, `test_exhausted_599_fails_after_five_attempts`, `test_the_retry_after_of_a_599_is_capped_too`), `test_transport.py` (not retried by default). Also seen in run 3: two real 599, each followed by success |
| AC-27 | `test_alerts.py` (`test_run_hourly_always_checks_and_logs_freshness_and_stale_data_does_not_fail_it`, webhook set and unset); run 3 logged 20 series and recorded the stale one |
| AC-28 | Manual: `build --no-cache`, then `publish gold` in the image on an internal Docker network (no internet, no volume): exit 0, four tables, the same three extension files before and after |
| AC-29 | `test_local_airflow.py` (`test_only_clean_removes_the_volumes`). `clean` was not run against Docker: the lake was to be kept |

**Manual checks in the image, no source called** (2026-12-28; keys blank, Open-Meteo never backfilled): with the lock held, exit 3, task `skipped`, DAG run `success`; with every step failing, exit 1, task and run `failed`.

**Demo runs** (statuses, counts and times only; UTC). Each log was searched for both keys before it was read: not found.
1. 2026-12-29 02:07Z: the backfill of `eia` succeeded; `entsoe` failed (HTTP 599, `day_ahead_price/FR`). The DAG was not triggered. Exit 1.
2. 02:35Z, run once more with the human's approval: the three backfills succeeded and the DAG ran; `ingest entsoe` failed (HTTP 599, `day_ahead_price/ES`), the other steps succeeded. Demo exit 1.
3. 12:04Z to 12:13Z, with D-40 to D-42: backfill `[2026-12-26T12:00Z, 2026-12-29T12:00Z)`; DAG run `success`, task `success`; `ingest eia`, `ingest entsoe`, `ingest openmeteo`, `publish gold` and the hourly run `succeeded`. **Demo exit 0.** `check-freshness` exit 4: 1 of 20 series stale (`entsoe/actual_load/DE-LU`, 9.0 h; OQ-11). Interchange lag: CISO 53.2 h, ERCO 55.2 h.

| Gold table (run 3) | CISO | DE-LU | ERCO | ES | FR | All |
|---|---|---|---|---|---|---|
| `fct_zone_hourly` | 153 | 168 | 153 | 192 | 168 | 834 |
| `fct_generation_hourly` | 1278 | 2197 | 1136 | 3024 | 1837 | 9472 |
| `dim_zone` | 1 | 1 | 1 | 1 | 1 | 5 |
| `dim_energy_source` | | | | | | 19 |

## Done when
- [x] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks (AC-18, AC-23, AC-28)
- [x] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green (locally; CI has not run)
- [x] Docs/README/CLAUDE.md commands updated if behaviour changed
