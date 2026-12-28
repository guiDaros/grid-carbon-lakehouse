# 001 — Project skeleton & storage spike: Tasks

> One task at a time. Each task leaves CI green (once CI exists) and includes its tests.

- [x] T1: `uv init` src-layout package `gridcarbon`, `.python-version` (3.12), `pyproject.toml` with ruff/mypy(strict)/pytest config (`-m "not integration"`, marker registered), `__version__`, Typer CLI with `--version`. Unit test. — FR-1, NFR-4, NFR-5
- [x] T2: `.pre-commit-config.yaml` (ruff, ruff-format, mypy, gitleaks), `.gitleaks.toml` allowlist for the Azurite key, `Makefile`. — NFR-3
- [x] T3: `.github/workflows/ci.yml`: lint+types, unit, gitleaks jobs. — AC-3 (partial)
- [x] T4: `config.py` + `logging.py` (JSON, `run_id`, optional context fields omitted, redaction, httpx logger WARNING). Tests incl. secret-never-logged. — FR-3, FR-4, NFR-2
- [x] T5: `windows.py` UTC half-open window + parser. Tests. — FR-6
- [x] T6: `storage.py` (location normalisation, `table_uri` per layout in design doc, delta-rs options, DuckDB setup; `create_table` helper moved to T8). Unit tests. — FR-5, FR-7
- [x] T7: `docker-compose.yml` (Azurite only), integration fixtures, CI integration job with Azurite service container. — AC-2 (infra)
- [x] T8: `create_table` helper in `storage.py`; SQ-1 + SQ-5 + SQ-6 tests. — AC-2
- [x] T9: SQ-2 test (or fallback documented). — AC-2
- [x] T10: SQ-3a + SQ-3b tests. — AC-2
- [x] T11: SQ-4, split on 2026-12-01 (scope change, see `design.md`). — AC-2
  - Deferred: dbt criterion, moved to the gold spec (see findings, SQ-4).
  - [x] T11a: round-trip type test without dbt (DuckDB → Arrow → delta-rs `MERGE`), local tables.
  - [ ] T11b: **superseded by spec 005** (dbt over silver: `docs/spikes/005-dbt-findings.md`; versions: 005 D-24). Was deferred to the gold spec: dbt-core 1.12.x needs `dbt-core-experimental-parser` (unpinned ~275 MB build-time download from GitHub) and 1.11.x conflicts with `pathspec` 1.0.4; see `docs/spikes/001-findings.md`, SQ-4.
  - Moved to the gold spec: dbt reading `az://` (credentials through a dbt-duckdb plugin calling `configure_duckdb`, and a test that the key does not leak in dbt's output).
- [x] T12: `sources/credentials.py` + `check-credentials` (respx unit tests; manual run with real keys). — FR-2, AC-4
- [x] T13: `docs/spikes/001-findings.md` (results, versions, fallbacks). Human then updates ADR statuses. — AC-6, AC-7
- [x] T14: Resolve ❓ items in `docs/sources.md` (human-led, Claude assists). — AC-8

**Timebox for T8–T11:** 3 working days. On failure: take the fallback, record it, move on.

## Done when
- [x] All acceptance criteria in `requirements.md` met — AC-1 to AC-8 ticked there.
- [x] ruff, mypy --strict, pytest (unit + integration), gitleaks green locally and in CI — 2026-12-28: `ruff`, `mypy`, unit and integration green locally; CI green on `main` (gitleaks included), confirmed by the human.
- [x] `CLAUDE.md` "Commands" section updated — `CLAUDE.md`, "Commands" (setup, lint, types, tests, Azurite, `check-credentials`).
