# 005 — Gold models and publish: Tasks

## PR grouping

| PR | Tasks | Notes |
|---|---|---|
| PR1 | Spec + T1 | Spec, spike, `dbt-core` and `dbt-duckdb` |
| PR2 | T2 to T6 | dbt models, seeds, tests, CI `dbt build` |
| PR3 | T7 to T11 | `publish gold`, end to end, real run, docs |

> Implement one task at a time. Each task leaves CI green and includes its tests.
> Tick the box and add the commit hash when done.
> Sizes (`~n`, added plus changed lines with tests) are estimates, not verified.
> **Evidence** is what is shown when the task is reported done.

### PR1
- [x] T1 [ca0ddc0] (~350): spike — dbt-duckdb over silver (local, Azurite; Windows, Linux), results to delta-rs without pyarrow, extension behaviour offline. — D-8, D-10. Evidence: `test_spike_dbt.py`, 10 passed on both; `docs/spikes/005-dbt-findings.md`.

### PR2
- [x] T2 [pending commit] (~300): dbt project skeleton, `dbt_plugin.py`, `gold/build.py`, `make_silver_lake.py`, staging views. — D-10, NFR-3, NFR-6, FR-15. Evidence: build on the generated lake, local and Azurite; key search.
- [x] T3 [pending commit] (~300): the three seeds, `relationships` on staging codes; the `oil` row cites SRREN (D-13). — FR-1, FR-2, AC-1, AC-2. Evidence: seed test; unmapped-code build failure.
- [x] T4 [pending commit] (~450): hourly series and completeness models. — FR-3, AC-3 to AC-6, AC-8. Evidence: hand-computed cases.
- [x] T5 [pending commit] (~450): gold models, score, contracts and tests. — FR-4 to FR-9, AC-7, AC-9 to AC-12. Evidence: hand-computed cases; each test seen failing once.
- [ ] T6 (~100): CI runs the build (integration job); `CLAUDE.md` "Commands" if a dbt command is added. — NFR-5, AC-20. Evidence: green run on the PR.

### PR3
- [ ] T7 (~350): gold schemas, conform and compare, `delta_io` delete-in-window and `replace_if_changed`. — FR-11, FR-12, AC-14 to AC-17. Evidence: unit tests, same input twice.
- [ ] T8 (~350): `publish.py`, `ops` counts (`null_hours` per zone), CLI, `CLAUDE.md` "Commands". — FR-10, FR-13, FR-14, AC-13, AC-18. OQ-6 decided 2026-12-23: no `ops.dq_results`. Evidence: CLI tests; `--help`.
- [ ] T9 (~300): end to end, local and `az://`. — NFR-1 to NFR-4, AC-15, AC-19. Evidence: `test_gold_e2e.py`.
- [ ] T10 REAL RUN: ingest one day of all three sources into a scratch lake, publish, publish again. Needs the API keys: who runs it is agreed before it starts. — AC-21 (manual), OQ-4, OQ-5. Evidence: `docs/sources.md`.
- [ ] T11 (~200): `docs/design-doc.md` (gold tables, section 6), `README.md`, `docs/runbook.md` if a new failure needs a step, AC status table here; OQ-7 recorded for the dashboard spec.

**Manual acceptance criteria:** AC-21.

## Done when
- [ ] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks
- [ ] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green
- [ ] Docs/README/CLAUDE.md commands updated if behaviour changed
