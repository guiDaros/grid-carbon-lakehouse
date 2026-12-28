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
- [x] T2 [f9cbab5] (~300): dbt project skeleton, `dbt_plugin.py`, `gold/build.py`, `make_silver_lake.py`, staging views. — D-10, NFR-3, NFR-6, FR-15. Evidence: build on the generated lake, local and Azurite; key search.
- [x] T3 [f9cbab5] (~300): the three seeds, `relationships` on staging codes; the `oil` row cites SRREN (D-13). — FR-1, FR-2, AC-1, AC-2. Evidence: seed test; unmapped-code build failure.
- [x] T4 [f9cbab5] (~450): hourly series and completeness models. — FR-3, AC-3 to AC-6, AC-8. Evidence: hand-computed cases.
- [x] T5 [f9cbab5] (~450): gold models, score, contracts and tests. — FR-4 to FR-9, AC-7, AC-9 to AC-12. Evidence: hand-computed cases; each test seen failing once.
- [x] T6 [f9cbab5] (~100): CI runs the build (integration job); `CLAUDE.md` "Commands" if a dbt command is added. — NFR-5, AC-20. Evidence: green CI run on PR #46 (reported by the human; Claude Code did not open it).

### PR3
- [x] T7 [pending commit] (~350): gold schemas, conform and compare, `delta_io` delete-in-window and `replace_if_changed`. — FR-11, FR-12, AC-14 to AC-17. Evidence: unit tests, same input twice.
- [x] T8 [pending commit] (~350): `publish.py`, `ops` counts (`null_hours` per zone), CLI, `CLAUDE.md` "Commands". — FR-10, FR-13, FR-14, AC-13, AC-18. OQ-6 decided 2026-12-23: no `ops.dq_results`. Evidence: CLI tests; `--help`.
- [x] T9 [pending commit] (~300): end to end, local and `az://`. — NFR-1 to NFR-4, AC-15, AC-19. Evidence: `test_gold_e2e.py`.
- [x] T10 [pending commit] REAL RUN: ingest one day of all three sources into a scratch lake, publish, publish again. Needs the API keys: who runs it is agreed before it starts. — AC-21 (manual), OQ-4, OQ-5. Evidence: `docs/sources.md`.
- [x] T11 [pending commit] (~200): `docs/design-doc.md` (gold tables, section 6), `README.md`, `docs/runbook.md` if a new failure needs a step, AC status table here; OQ-7 recorded for the dashboard spec (`docs/design-doc.md`, section 6).

**Manual acceptance criteria:** AC-21.

## Acceptance criteria status (2026-12-28)

21 fully proven, 0 partly: 20 by tests or CI, 1 manual (AC-21). Tests show our code's behaviour on invented or recorded data, not that the factors or the DE-LU rule are right, and nothing about ADLS. Rules = `test_gold_rules.py`, e2e = `test_gold_e2e.py` (local and Azurite).

| AC | Status | Evidence |
|---|---|---|
| AC-1 | proven | `test_gold_seeds.py` |
| AC-2 | proven | Rules (both sources named); e2e (`publish gold` with `B99` writes nothing) |
| AC-3 | proven | Rules (hourly values; incomplete hour counted) |
| AC-4 | proven | Rules (finest full resolution) |
| AC-5 | proven | Rules (change of direction) |
| AC-6 | proven | Rules (missing series); e2e (`null_hours` in `ops.pipeline_runs`) |
| AC-7 | proven | Rules (known mix) |
| AC-8 | proven | Rules (negative EIA value) |
| AC-9 | proven | Rules (demand and price) |
| AC-10 | proven | Rules (weather of ended hours) |
| AC-11 | proven | Rules (US and EU score) |
| AC-12 | proven | Rules (duplicate key, out of range, unknown zone; every dbt test seen failing) |
| AC-13 | proven | e2e (failing range test) |
| AC-14 | proven | e2e (gold table with another schema); `test_gold_conform.py` |
| AC-15 | proven | e2e (second publish); `test_delta_io_delete.py` |
| AC-16 | proven | e2e (revised load) |
| AC-17 | proven | e2e (window); `test_delta_io_delete.py` |
| AC-18 | proven | e2e (succeeded, failed, missing table); `test_cli_publish.py` |
| AC-19 | proven | e2e on Azurite (JSON lines; key in no log, dbt file, database, run row or blob) |
| AC-20 | proven | `ci.yml`, step "dbt build on a lake from the recorded fixtures"; green on PR #46 as reported by the human |
| AC-21 | proven | Manual: `docs/sources.md`, "Gold real run (spec 005)" |

## Done when
- [x] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks — All 21 ticked there; status table above.
- [x] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green — 2026-12-28: `ruff`, `mypy`, unit and integration green locally on Windows (Linux: WSL), gitleaks over the changed files; CI has not run on PR3 yet.
- [x] Docs/README/CLAUDE.md commands updated if behaviour changed — `CLAUDE.md` "Commands"; README, "Gold: build and publish".
