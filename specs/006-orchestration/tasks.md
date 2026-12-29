# 006 — Orchestration: Tasks

## PR grouping

| PR | Tasks | Notes |
|---|---|---|
| PR1 | Spec + T1 to T5 | `run hourly`, lock, reaper, freshness |
| PR2 | T6 to T8 | Discord webhook alerts, de-duplication state in `ops`, URL treated as a secret |
| PR3 | T9 to T11 | Airflow 3 local (separate image), one hourly DAG, `make up` / `make demo`, demo run, docs |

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
- [x] T6 [pending commit]: detail FR-7 to FR-9, answer OQ-4; SLA decisions D-16 to D-18; ADR-0014. Evidence: the diff of `requirements.md`, `design.md`, `docs/adr/`; `test_freshness.py` (lead rule, 60 h).
- [x] T7 [pending commit]: alert state under `ops/`, de-duplication, the four kinds. — AC-15, AC-19, AC-20. Evidence: `test_alerts.py`, `test_alerts_state.py`.
- [x] T8 [pending commit]: webhook sender, the URL as a secret, `ops send-test-alert`. — AC-16, AC-21 to AC-23. Evidence: `test_alerts.py`; the real test message (below).

### PR3
- [ ] T9: Airflow 3 image and Compose services; answer OQ-5.
- [ ] T10: hourly DAG, `make up` / `make demo`. — AC-17.
- [ ] T11: demo run and docs. — AC-18 (manual).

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
| AC-23 | manual: `ops send-test-alert` run once on 2026-12-28 against the real webhook, exit 0, log free of the URL and token. Arrival in the channel not checked. |

## Done when
- [ ] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks
- [ ] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green
- [ ] Docs/README/CLAUDE.md commands updated if behaviour changed
