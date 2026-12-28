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
- [x] T2 [d01075b] (~400): `openmeteo/config.py`, `requests.py`, `planner.py`, pure. — FR-2 to FR-5, D-3, AC-3 to AC-6. Evidence: planner and request tests.
- [x] T3 [d01075b] (~200): `openmeteo/client.py` over the keyless core. — NFR-1 to NFR-3, AC-21, AC-22 (partial). Evidence: `respx` tests.
- [x] T4 [d01075b] (~300, fixtures excluded): `tests/tools/record_openmeteo_fixtures.py`; fixture rules in `.gitattributes` and `.pre-commit-config.yaml`. — D-14. Evidence: recorder tests with `respx`.
- [x] RECORDER RUN [d01075b] (Claude Code, network for this step only): commit-ready fixtures; answers to OQ-1 to OQ-6 in `docs/sources.md`; apply D-17 and the `end_hour` evidence; `design.md` and `requirements.md` updated (with approval for the latter). — AC-24 (manual). Evidence: the findings table; file sizes under the large-file hook.
- [x] T5 [d01075b] (~450): `models.py`, `parser.py`, pure. — FR-8 to FR-10, D-10, AC-9 to AC-12. Evidence: tests on fixtures and hand-written JSON.

### PR3
- [x] T6a [pending commit] (~200): bronze append and quarantine in `writers.py`. — FR-7, AC-8. Evidence: `test_openmeteo_writers.py` byte round trip.
- [x] T6b [pending commit] (~300): silver schema and `MERGE`. — FR-12, AC-14, AC-15. Evidence: same merge twice; revision test.
- [x] T7a [pending commit] (~400): `ingest.py` over `run.py`: order, guard, watermark; `skipped_hours` per (zone, chunk) in `ops.StreamCounts` and `route_counts`. — FR-6, FR-11, FR-13, FR-15, AC-7, AC-10, AC-11, AC-13, AC-16, AC-17. Evidence: `test_openmeteo_ingest.py`.
- [x] T7b [pending commit] (~250): end-of-run check, `empty_zones`, earliest-date check (D-23), CLI command, `CLAUDE.md` "Commands" line. — FR-1, FR-14, FR-15, AC-2, AC-18 to AC-20, AC-26. Evidence: CLI tests; `--help`.
- [x] T8 [pending commit] (~300): end-to-end on fixtures, local and over `az://`. — NFR-5, AC-1, AC-14. Evidence: `test_openmeteo_e2e.py`, 2 passed (local, Azurite).
- [x] T9 [pending commit] REAL RUN (Claude Code, network for this step only; throwaway lake): backfill, regular run, rerun, later rerun. — AC-25 (manual). Evidence: `docs/sources.md`, "Open-Meteo real run".
- [x] T10 [pending commit] (~200): `docs/sources.md`, `docs/design-doc.md`, `README.md` (attribution, D-18), ADR-0005 note, AC status table here. `docs/runbook.md`: no change.

**Manual acceptance criteria:** AC-24 and AC-25.

## Acceptance criteria status (2026-12-21)

25 fully proven, 1 partly (AC-24). Tests show our code's behaviour, not Open-Meteo's or ADLS's.

| AC | Status | Evidence |
|---|---|---|
| AC-1 | proven | `test_openmeteo_ingest.py` (backfill: hosts, coordinates, parameters, rows); bodies cut from recorded values |
| AC-2 | proven | `test_openmeteo_ingest.py` (bad window cases, end at the current hour) |
| AC-3 | proven | `test_openmeteo_planner.py` (padding); `test_openmeteo_ingest.py` (both windows on every log line) |
| AC-4 | proven | `test_openmeteo_planner.py`; `test_openmeteo_ingest.py` (no watermark: no request) |
| AC-5 | proven | `test_openmeteo_planner.py`; `test_openmeteo_ingest.py` (gap limit through the CLI) |
| AC-6 | proven | `test_openmeteo_ingest.py` (regular run requests); `test_openmeteo_planner.py` |
| AC-7 | proven | `test_openmeteo_ingest.py` (second zone fails) |
| AC-8 | proven | `test_openmeteo_writers.py`; `test_openmeteo_ingest.py` and `test_openmeteo_e2e.py` (recorded forecast bytes in bronze) |
| AC-9 | proven | `test_openmeteo_parser.py`; `test_openmeteo_ingest.py` (radiation of the next hour) |
| AC-10 | proven | `test_openmeteo_ingest.py` (ten violations: bronze only); `test_openmeteo_parser.py` |
| AC-11 | proven | `test_openmeteo_ingest.py` (null hour keeps the stored row, count in `route_counts`) |
| AC-12 | proven | `test_openmeteo_ingest.py` (range, text, boolean); `test_openmeteo_parser.py` |
| AC-13 | proven | `test_openmeteo_ingest.py` (4 of 80 passes, 5 of 80 fails) |
| AC-14 | proven | `test_openmeteo_e2e.py` (local and Azurite); `test_openmeteo_writers.py` |
| AC-15 | proven | `test_openmeteo_writers.py`; `test_openmeteo_e2e.py` |
| AC-16 | proven | `test_openmeteo_ingest.py` (future hours, EIA and ENTSO-E rows unchanged) |
| AC-17 | proven | `test_openmeteo_ingest.py` (older, disjoint); concurrent `MERGE`: `test_ops_watermarks.py`, on the shared function |
| AC-18 | proven | `test_openmeteo_ingest.py` (two zones with only future data) |
| AC-19 | proven | `test_openmeteo_ingest.py`; `test_openmeteo_e2e.py` |
| AC-20 | proven | `test_openmeteo_ingest.py`; `test_openmeteo_e2e.py` |
| AC-21 | proven | `test_transport_keyless.py`, `test_openmeteo_client.py` |
| AC-22 | proven | `test_openmeteo_ingest.py` (400, 500, transport error); `test_openmeteo_client.py` |
| AC-23 | proven | PR1 (2300e05); spec 002 and 003 tests unchanged since and passing |
| AC-24 | partly | **Partly.** `sources.md` recorder run holds OQ-1 to OQ-3, OQ-5, OQ-6 and host agreement; the change between runs (rest of OQ-4) was only answered in T9, after the parser. That the answers preceded T5 cannot be shown from git (one commit, d01075b) |
| AC-25 | proven | Manual: `docs/sources.md`, "Open-Meteo real run" |
| AC-26 | proven | `test_openmeteo_ingest.py` (zone with only nulls); `test_openmeteo_parser.py` |

## Done when
- [ ] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks
- [x] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green — 2026-12-28: `ruff`, `mypy`, unit and integration green locally; CI green on `main` (gitleaks included), confirmed by the human.
- [x] Docs/README/CLAUDE.md commands updated if behaviour changed — `CLAUDE.md` "Commands"; README, "Weather ingestion".
