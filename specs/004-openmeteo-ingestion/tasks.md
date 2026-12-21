# 004 — Open-Meteo weather ingestion: Tasks

## PR grouping

| PR | Tasks | Notes |
|---|---|---|
| PR1 | Spec + T1a to T1d | Refactor only; no Open-Meteo behaviour |
| PR2 | T2 to T5, recorder run | Config, planner, client, recorder and fixtures, parser. A review stop after the recorder run if it applies the D-17 fallback or shows `end_hour` is exclusive |
| PR3 | T6 to T10 | Writers, orchestration, CLI, end-to-end, real run, docs (ADR updates if a decision changes one) |

> Implement one task at a time. Each task leaves CI green and includes its tests.
> Tick the box and add the commit hash when done.
> Sizes (`~n`, added plus changed lines with tests) are estimates, not verified.
> **Evidence** is what is shown when the task is reported done.

### PR1
- [x] T1a [2300e05] (~250, mostly moved): `regular_window`, `backfill_window`, `coverage_chunk` into `coverage.py`; both planners call them. — D-15, FR-16. Evidence: suites green; `tests/` diff is import lines.
- [x] T1b [2300e05] (~120): `bronze.py` with the shared schema. — D-15. Evidence: suites green; schema equality unchanged.
- [x] T1c [2300e05] (~120): optional key in `SourceClient`; new tests for spacing, retries and no key parameter. — D-12, AC-21. Evidence: new tests; `test_transport.py` existing cases unchanged.
- [x] T1d [2300e05] (~500, mostly moved; over the guideline: the skeleton is reviewed as one): `run.py`; both `ingest.py` use it. — D-15, FR-16, AC-23. Evidence: unit and integration suites green, `ruff`, `mypy --strict`, reviewed test diff.

### PR2
- [x] T2 [pending commit] (~400): `openmeteo/config.py`, `requests.py`, `planner.py`, pure. — FR-2 to FR-5, D-3, AC-3 to AC-6. Evidence: planner and request tests.
- [x] T3 [pending commit] (~200): `openmeteo/client.py` over the keyless core. — NFR-1 to NFR-3, AC-21, AC-22 (partial). Evidence: `respx` tests.
- [x] T4 [pending commit] (~300, fixtures excluded): `tests/tools/record_openmeteo_fixtures.py`; fixture rules in `.gitattributes` and `.pre-commit-config.yaml`. — D-14. Evidence: recorder tests with `respx`.
- [x] RECORDER RUN [pending commit] (Claude Code, network for this step only): commit-ready fixtures; answers to OQ-1 to OQ-6 in `docs/sources.md`; apply D-17 and the `end_hour` evidence; `design.md` and `requirements.md` updated (with approval for the latter). — AC-24 (manual). Evidence: the findings table; file sizes under the large-file hook.
- [x] T5 [pending commit] (~450): `models.py`, `parser.py`, pure. — FR-8 to FR-10, D-10, AC-9 to AC-12. Evidence: tests on fixtures and hand-written JSON.

### PR3
- [ ] T6a (~200): bronze append and quarantine in `writers.py`. — FR-7, AC-8. Evidence: byte round-trip test.
- [ ] T6b (~300): silver schema and `MERGE`. — FR-12, AC-14, AC-15. Evidence: same window twice; revision test.
- [ ] T7a (~400): `ingest.py` over `run.py`: order, guard, watermark; `skipped_hours` per (zone, chunk) in `ops.StreamCounts` and `route_counts`. — FR-6, FR-11, FR-13, FR-15, AC-7, AC-10, AC-11, AC-13, AC-16, AC-17. Evidence: run tests on local tables.
- [ ] T7b (~250): end-of-run check, `empty_zones`, CLI command, `CLAUDE.md` "Commands" line. — FR-1, FR-14, FR-15, AC-2, AC-18 to AC-20, AC-26. Evidence: CLI tests; `--help`.
- [ ] T8 (~300): end-to-end on fixtures, local and twice over `az://`. — NFR-5, AC-1, AC-14, AC-22. Evidence: integration run output.
- [ ] T9 REAL RUN (Claude Code, network for this step only; throwaway lake): backfill, regular run, rerun, later rerun. — AC-25 (manual). Evidence: counts in `docs/sources.md`, "Open-Meteo real run".
- [ ] T10 (~200): `docs/sources.md` (findings, attribution), `docs/design-doc.md` (dataset, time convention), `README.md` (how to run, limitations, CC BY attribution link (D-18)), `docs/runbook.md` if needed, AC status table here.

**Manual acceptance criteria:** AC-24 and AC-25.

## Done when
- [ ] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks
- [ ] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green
- [ ] Docs/README/CLAUDE.md commands updated if behaviour changed
