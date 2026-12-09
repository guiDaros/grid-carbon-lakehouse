# 002 — EIA ingestion: Tasks

> Implement one task at a time, one PR per task. Each task leaves CI green and includes its tests.
> Tick the box and add the commit hash when done.
> Some tasks are split (a/b) to keep a PR under about 400 changed lines, fixtures excluded. The
> sizes behind the splits are estimates, not verified.

- [x] T1 (4b35640): `tenacity` and `arro3-core>=0.9.1` in `pyproject.toml` and `uv.lock`; `sources/eia/__init__.py` and `sources/eia/config.py` with the typed constants of `design.md`. Tests: constant values; guard that fails on `ZoneInfo(` in any file under `src/`. — D-34, AC-23
- [x] T2 (a64fb73): `sources/eia/planner.py`, pure, taking `now` and `covered_through` per (route, respondent) as plain values: regular window (D-29, D-37, D-38), backfill window, `DF` window, chunks, D-23 alignment rejection, coverage-advance rule (D-38), rejection of a future backfill `--end` (D-39). No network, no storage. Unit tests. — FR-2, FR-10, FR-11, AC-2 (partial), AC-13, AC-14 (partial), AC-15 (partial), AC-26 (partial), AC-27
- [x] T3a (36dcbfe): split because creation and `MERGE` are reviewed separately. `delta_io.py` create-if-missing with protocol, schema and partition check, `append` with schema comparison; `partition_by` in `storage.create_table`. Unit tests on local tables, integration tests on Azurite. — FR-5 (partial), AC-5 (partial)
- [x] T3b (e249149): `delta_io.py` `MERGE` with parenthesised NULL-safe change predicate, insert-only `MERGE`, `retry_on_conflict`, timestamp-safe delta-rs `QueryBuilder` reads (not verified until tested here). Unit and Azurite integration tests, including rerun with no new commit. — FR-8 (partial), AC-5 (partial), AC-21 (partial)
- [x] T4 (3929d5a, 6b60dde): `echo.py` (raw, URL-encoded, three base64 alignments), `sources/eia/requests.py` (parameters without the key, `fromba` filter, separate `DF`), `tests/tools/record_eia_fixtures.py` (writes bytes in binary mode, windows of a few hours, multi-page cases for `fuel-type-data` and `interchange-data` forced with a small `length`; fixtures stay small for `check-added-large-files`, default 500 KB, windows well below it); the recorder fails if any (route, respondent) returns zero rows; `.gitattributes` with `tests/fixtures/eia/** -text`; exclude `tests/fixtures/eia/` from `trailing-whitespace` and `end-of-file-fixer` only. Tests with a fake key and `respx`. — FR-3, NFR-3, AC-15, AC-16, AC-17 (partial), AC-24
- [x] HUMAN STEP (after T4): Guilherme runs the recorder with the real key, runs gitleaks on the files, records the echo result per route in `docs/sources.md`, and commits the fixtures. This answers OQ-12, records AC-11 and provides the evidence for AC-3. T5b, T6a and later tasks that read fixtures depend on it. — AC-3 (evidence), AC-11 (manual). Done 2026-12-08: results in `docs/sources.md`, "Recorder run (spec 002, T4)".
- [x] T5a (0b82d7d): split from pagination to keep the PR small. `sources/eia/client.py`, one request: throttle covering retries, retry policy with `Retry-After`, status handling, echo check, errors without URL, body or `httpx` exception text. Unit tests with fake clock. Does not need fixtures. — NFR-1, NFR-2, NFR-3, AC-8, AC-9, AC-10 (partial), AC-17 (partial)
- [x] T5b (8fab494): pagination with `offset`, `total` checks, envelope model in `sources/eia/models.py`. Unit tests, with recorded paginated responses. Needs fixtures. — FR-4, AC-4 (partial), AC-19 (partial)
- [x] T6a (9a63af9): split from the parser so that the fixture checks are reviewed on their own. Row models per route, `value_hash` and `record_hash` in `sources/eia/tables.py`. Tests on fixtures: `start` and `end` inclusive per route; `NG` equals the fuel-type sum at L and not at L ± 1h (a failure goes to the human, the test is not loosened). Needs fixtures. — FR-6 (partial), AC-3, AC-25
- [x] T6b: `sources/eia/parser.py` over bronze payload bytes: `period_start_utc`, nulls, exact and conflicting duplicates, quarantine records. Unit tests. Needs fixtures. — FR-6, FR-7, FR-9, AC-12 (partial), AC-18 (partial)
- [ ] T7: bronze writer and quarantine insert-only `MERGE` in `sources/eia/writers.py`, with their schemas. Unit tests: payload bytes round-trip, partition column, rerun appends bronze and adds no quarantine rows. — FR-5, FR-7, AC-12, AC-18
- [ ] T8: silver `MERGE` for the three tables, `first_seen_at`, `last_updated_at`, `revision_count`, `last_run_id`. Unit tests: same window twice, revision, `is_forecast`. — FR-8, FR-9, AC-5 (partial), AC-6 (partial), AC-7 (partial), AC-20
- [ ] T9a: split because watermarks and run records are independent. `ops.py` coverage watermarks keyed by (source, route, respondent): advance after silver, contiguity, never regress, retry-with-reread, disjoint warning, none for `DF`. Unit tests on disjoint, contiguous, first, multi-chunk and all-null cases; Azurite test with two writers. — FR-11, AC-7, AC-21, AC-26
- [ ] T9b: `ops.py` `pipeline_runs`: `MERGE` on `run_id`, status, windows, counts, error summary without secrets. Unit tests. — FR-12, AC-22 (partial)
- [ ] T10a: split because orchestration and CLI together are too large. `sources/eia/ingest.py`: stream and chunk order, write order, stop at first failure, counts. Tests with `respx` and local tables: multi-page, failed page, echo in chunk 2, invalid record. Note: the run creates exactly one EiaClient, so the throttle holds per process (D-25). — FR-1, AC-4, AC-17, AC-19
- [ ] T10b: `gridcarbon ingest eia [--start --end]` in `cli.py`, `run_id` in `ctx.obj`, log context. End-to-end tests (local, and twice over `az://`). `CLAUDE.md` "Commands" updated. — FR-1, FR-2, FR-10, FR-12, NFR-4, NFR-5, AC-2, AC-5, AC-6, AC-10, AC-14, AC-22
- [ ] HUMAN STEP (after T10b): real run, backfill of 1 day with the configured respondents (CISO and ERCO). Check row counts, `covered_through`, logs for the key, and a second run with no silver change; confirm each of the three silver tables has rows for both CISO and ERCO (manual).
- [ ] T11: docs: `docs/sources.md` (findings 6 and 12, recorder results), `windows.py` docstring (D-23), `docs/design-doc.md` sections 4 and 5 (coverage watermark) and dataset names, `CLAUDE.md` to read "delta-rs is the only writer; DuckDB/dbt read for transformations; ingestion may read ops tables with delta-rs", `README.md` "Future" (rebuild from bronze; per-series freshness over silver, required in the orchestration spec). — D-33, D-38

**Manual acceptance criteria:** AC-1 (facet list check, noted as done on 2026-12-04 in `requirements.md`) and AC-11 (HUMAN STEP after T4). AC-3 and AC-25 are automated tests whose fixtures come from a manual recording.

**Timebox:** 10 working days for T1–T11, human steps included. On overrun: stop and review scope with the human; do not drop tests.

**Checkpoint:** if T6 is not merged by day 6, re-plan.

## Done when
- [ ] All acceptance criteria in `requirements.md` have a passing test, or are recorded as manual checks
- [ ] `ruff`, `mypy --strict`, `pytest` (unit and integration) and gitleaks green
- [ ] Docs/README/CLAUDE.md commands updated if behaviour changed
