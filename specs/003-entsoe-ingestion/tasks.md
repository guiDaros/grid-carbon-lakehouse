# 003 — ENTSO-E ingestion: Tasks

## PR grouping

Decided 2026-12-15 (replaces the ten-PR plan of 2026-12-10): three PRs. Task numbers are unchanged; where this differs from "one PR per task" below, this section applies.

| PR | Tasks | Notes |
|---|---|---|
| PR1 | T4 + HUMAN STEP + T5a + T5b | Recorder and sanitizer, the real run, OQ answers and silver keys, then the parser |
| PR2 | T6a + T6b + T7a + T7b + T8 + HUMAN real run | Writers, orchestration, end-of-run no-data check, CLI, end-to-end. One review stop after T7a. The real run happens before merge |
| PR3 | T9 | Docs, AC status table, runbook note, plus a rewrite of `docs/adr/0005` by Claude Code from the specs (no manual rewrite) |

> Implement one task at a time, one PR per task. Each task leaves CI green and includes its tests.
> Tick the box and add the commit hash when done.
> Tasks are split (a/b/c) to keep a PR under about 400 changed lines, fixtures excluded. The sizes
> (`~n`, added plus changed lines with tests) are estimates, not verified.

- [x] T1a [498df40] (~400, mostly moved): refactor, move-only. `coverage.py` from `sources/eia/planner.py`; `ops.py` imports it, takes `OPS_COMMIT_ATTEMPTS` and imports nothing from `sources/`. Fixes the stale D-41 note in `specs/002-eia-ingestion/design.md`. Tests: spec 002 suites, import lines only. — D-14, FR-16, AC-26 (partial)
- [x] T1b [e345a43] (~450, mostly moved): refactor, move-only. `sources/transport.py` (`SourceClient`) from `sources/eia/client.py` and the retry constants of `config.py`; `EiaClient` delegates. Parameters: throttle interval, key parameter, error classes, log names. Tests: spec 002 suites, import lines only; same log events and error class names. — D-14, FR-16, AC-26 (partial)
- [x] T1c [28d7a2b] (~500, mostly moved): refactor, move-only. `quarantine.py` (record, schema, D-51 guard, dedup, `MERGE`), `hashing.py` (replaces `sources/eia/tables.py`), `arrow.py`. Tests: spec 002 unit and integration suites, import lines only. — D-14, FR-16, AC-26
- [x] T2a [0b632b3] (~300): `sources/entsoe/config.py` and `requests.py`: constants, EIC candidates marked unverified, parameters per dataset without the token, `periodStart` / `periodEnd`. Pure. Unit tests. — FR-1 (partial), D-1, D-2
- [x] T2b [0b632b3] (~400): `sources/entsoe/planner.py`, pure: regular window over nine pairs, 7-day gap, backfill window, alignment and future `--end`, chunks, `A44` +48 h, clipping of the coverage chunk to `end`. Unit tests. — FR-2, FR-3, FR-4, FR-17, AC-3, AC-4, AC-5, AC-29 (partial), AC-30 (partial)
- [x] T3 [5938d15] (~450): `sources/entsoe/client.py` over the shared core with `securityToken`; `documents.py` (`DOCTYPE` refusal, parse, root, no-data classification). 429 retried, honouring `Retry-After` up to 60 s; 400 and 401 not retried; 200 + acknowledgement + 999 is no data, 400 + 999 a failed request. Unit tests: retry and throttle with a fake clock, token echo, redirect, external-entity and amplification probes. — FR-10, NFR-1, NFR-2, NFR-6, AC-21, AC-22, AC-24 (partial), AC-40 (partial)
- [x] T4 [83e1d74, 845a8b6; PR1 merged in 7fec2e1] (~450 recorder + ~300 sanitizer, fixtures excluded): `tests/tools/record_entsoe_fixtures.py`: token from `ENTSOE_API_TOKEN` only; every byte checked for it; nothing written on any failure. Small windows for DE-LU, FR, ES x `A75`, `A65`, `A44`, failing on a pair without data; a window that captures mixed resolutions, if any zone has them; a DST window; the 200 / 999 case on purpose; one 400; the size of a 7-day `A75` response; a report of resolutions, curve types, header elements, `DOCTYPE`, paging and compression. The recorder writes to the git-ignored `tests/fixtures/entsoe-raw/` (D-27); `tests/tools/sanitize_entsoe_fixtures.py` makes the committed `tests/fixtures/entsoe/` from it (numeric values replaced by synthetic ones in the same format). `.gitattributes` and `.pre-commit-config.yaml` rules for `tests/fixtures/entsoe/`. Files must stay under `check-added-large-files` (default 500 KB): shorten windows if not. Tests with a fake token and `respx`; sanitizer tests on hand-written XML. — D-15, D-27, AC-25
- [x] HUMAN STEP (after T4) [done 2026-12-16; findings in `docs/sources.md`, "ENTSO-E recorder run"]: Guilherme runs the recorder with the real token (raw files stay local), runs the sanitizer, runs gitleaks on `tests/fixtures/entsoe/`, records the findings in `docs/sources.md` and commits the sanitized fixtures only. Answers OQ-1 to OQ-4, OQ-7 and OQ-10. Then `design.md` and `requirements.md` are updated with the answers and the silver keys are fixed. T5a and later tasks depend on it. — AC-27 (manual)
- [x] T5a [845a8b6] (~450): `sources/entsoe/parser.py`, structure: `Period` header, `A01` and `A03` checks, `A03` expansion, interval times, mixed resolutions. Pure. Tests on fixtures and hand-written XML. Needs the HUMAN STEP. — FR-8, FR-9, FR-19 (partial), D-25, AC-8, AC-9, AC-34, AC-35, AC-39 (partial)
- [x] T5b [845a8b6] (~450): `models.py`, series header (direction, sequence), point validation, duplicates by silver key, quarantine records with their series header, published-point counts. Pure. Tests on fixtures. — FR-11, FR-12, D-19, D-21, AC-12 (partial), AC-17 (partial), AC-36 (partial)
- [x] T6a [pending commit] (~300): `sources/entsoe/writers.py`: bronze append and quarantine through the shared module. Unit tests: payload bytes round-trip, no token in `params`, rerun appends bronze only. — FR-6, AC-7
- [x] T6b [pending commit] (~400): silver schemas and `MERGE` for the three datasets with the fixed keys and revision metadata. Unit tests: same window twice, revision, negative price, two resolutions at one start. — FR-7, FR-13, NFR-7, AC-15 (partial), AC-16, AC-17
- [x] T7a [pending commit] (~600, over the guideline: the write order is reviewed as one): `sources/entsoe/ingest.py`: dataset, zone and chunk order; UTF-8 check, bronze, parse, quarantine, D-51 guard with the `<dataset>/<zone>` label, silver, watermark only for a chunk with data, clipped to `end`; stop at the first technical failure; `pipeline_runs`. `RunError.detail` in `ops.py` (config values only). Tests with `respx` and local tables. — FR-5, FR-12, FR-14, FR-15, D-22, D-23, AC-6, AC-10, AC-11, AC-13, AC-14, AC-18, AC-19, AC-31, AC-36, AC-37, AC-38, AC-39, AC-40
- [x] T7b [pending commit] (~400): end-of-run no-data check; `gridcarbon ingest entsoe [--start --end]` in `cli.py` with log context; `CLAUDE.md` "Commands" line. — FR-1, FR-2, FR-18, NFR-4, AC-2, AC-20, AC-32, AC-33
- [x] T8 [pending commit] (~350): end-to-end tests on fixtures, local and twice over `az://`; token search over every table and log. — NFR-5, AC-1, AC-15, AC-23, AC-24, AC-26, AC-29, AC-30
- [ ] HUMAN STEP (in PR2, before merge): real run with the real token: backfill of 1 day, regular run, rerun. Rows per pair, rerun counts, watermarks, publication lag and a token search over logs and bronze go to `docs/sources.md`. — AC-28 (manual)
- [ ] T9 (~250): `docs/sources.md` (ENTSO-E findings, D-26 sources), `docs/design-doc.md` (dataset names, resolution in silver), `docs/runbook.md` (new: manual procedure for a long upstream outage), `README.md` known limitations, AC status table in this file; rewrite of `docs/adr/0005` by Claude Code from the specs (no manual rewrite; ADR-0005's natural-key example gains `resolution`). Note: the one-year range limit (D-26) comes from a secondary source (apis.io rate-limit profile); it is not verified; low risk with 7-day chunks. Record it in `docs/sources.md` as secondary. — D-9, D-20, D-24

**Manual acceptance criteria:** AC-27 (HUMAN STEP after T4) and AC-28 (HUMAN STEP in T8).

## Done when
- [ ] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks
- [ ] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green
- [ ] Docs/README/CLAUDE.md commands updated if behaviour changed
