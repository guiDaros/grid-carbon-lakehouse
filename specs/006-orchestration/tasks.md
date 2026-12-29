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
- [x] T1 [pending commit]: run lock, local and blob lease; every writing command takes it; exit 3; `azure-storage-blob` to the runtime dependencies. — FR-2, FR-3, AC-1 to AC-4, D-14. Evidence: `test_lock.py`, `test_lock_azurite.py`, `test_cli_ops.py` (exit 3 for the six commands).
- [x] T2 [pending commit]: `parent_run_id` with in-place upgrade, `reap_stale_runs`, `ops reap-stale-runs`. — FR-5, AC-9, AC-10. Evidence: `test_reaper.py`.
- [x] T3 [pending commit]: `run hourly`. — FR-1, FR-4, AC-5 to AC-8. Evidence: `test_hourly.py`, `test_orchestration_e2e.py` (local and Azurite).
- [x] T4 [pending commit]: `ops check-freshness` and the SLAs. — FR-6, AC-11 to AC-14. Evidence: `test_freshness.py`, `test_cli_ops.py`, `test_orchestration_e2e.py`. The SLA values are still Proposed.
- [x] T5 [pending commit]: docs: ADR-0003 note (asked for), `docs/design-doc.md`, `docs/runbook.md`, `README.md`, `CLAUDE.md` "Commands". Evidence: the diff of those files.

### PR2
- [ ] T6: detail FR-7 to FR-9 and answer OQ-4.
- [ ] T7: alert state under `ops/`, de-duplication. — AC-15.
- [ ] T8: webhook sender; the URL as a secret. — AC-16.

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

## Done when
- [ ] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks
- [ ] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green
- [ ] Docs/README/CLAUDE.md commands updated if behaviour changed
