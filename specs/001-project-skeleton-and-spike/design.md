# 001 — Project skeleton & storage spike: Design

## Overview
A `uv`-managed src-layout package with a Typer CLI and shared `config`, `logging`, `windows` and `storage` modules, plus CI and an integration-test suite that answers the spike questions against Azurite. The spike is not throwaway: it exercises the production `storage` module, and the tests remain as regression tests. All code follows full standards (mypy --strict, tests).

## Components & files
| Path | Responsibility |
|---|---|
| `.python-version` | `3.12` |
| `pyproject.toml` | Metadata, deps, ruff/mypy/pytest config (`addopts = -m "not integration"`, marker registered), `gridcarbon` script |
| `src/gridcarbon/__init__.py` | `__version__` |
| `src/gridcarbon/cli.py` | Typer app: `--version`, `check-credentials` |
| `src/gridcarbon/config.py` | `Settings` (pydantic-settings); storage location normalisation (FR-5) |
| `src/gridcarbon/logging.py` | structlog JSON; `run_id` binding; redaction processor for `api_key`/`securityToken`/`token`/`key` params and Azure storage secrets (`account_key`/`AccountKey`/`SharedAccessSignature`/`sig`); `httpx`/`httpcore` loggers at WARNING |
| `src/gridcarbon/windows.py` | `TimeWindow` (UTC, half-open) + parser (FR-6) |
| `src/gridcarbon/storage.py` | `table_uri(root, layer, source, dataset)` (`source` is `None` for gold and ops), delta-rs `storage_options` and DuckDB setup statements, both wrapped in `pydantic.Secret`; `configure_duckdb(connection, root, settings)`, which executes those statements and replaces any error with `DuckDBSetupError` (added in T9); `create_table(uri, schema, settings)` pinning reader 1 / writer 2 with no table features, rejecting schemas that need one (SQ-6, added in T8); `duckdb_location(uri)` for `delta_scan` |
| `src/gridcarbon/sources/credentials.py` | One minimal request per source (no retries, 30 s timeout); returns `CheckResult(source, status, reason)`; never includes the URL, exception messages or response bodies in results (T12) |
| `tests/unit/` | config, windows, storage, logging redaction, CLI, credentials check (HTTP mocked with `respx`, fake keys only) |
| `tests/integration/conftest.py` | Azurite fixtures: unique container per session, cleanup. Unreachable emulator: skip locally, fail when `CI` is set |
| `tests/integration/test_spike_*.py`, `spike_support.py` | SQ-1 … SQ-6, one file per question, plus the endpoint and redaction checks; shared sample table |
| `docker-compose.yml` | `azurite` service only |
| `.pre-commit-config.yaml` | ruff, ruff-format, mypy, gitleaks, whitespace hooks |
| `.gitleaks.toml` | Allowlist for the public Azurite dev account key |
| `.github/workflows/ci.yml` | Jobs: lint+types, unit, integration (Azurite service), gitleaks |
| `Makefile` | `setup`, `lint`, `test`, `test-integration`, `up`, `down` |
| `docs/spikes/001-findings.md` | Spike results |

## Storage access (FR-5, ADR-0011 amendment)
- Local dev: path → `file:///abs/path`.
- Azurite and ADLS: `az://<container>/<prefix>` (Blob API). Azurite does not emulate the ADLS Gen2 `dfs` endpoint, so using `abfss://` would leave the prod code path untested.
- Azurite connection: account name/key, the connection string's `BlobEndpoint` (account path included) as the endpoint, and allow-http in delta-rs `storage_options`; DuckDB via an Azure secret with the connection string.
- `use_emulator` is explicitly `false`: in emulator mode delta-rs ignores the endpoint and connects to `127.0.0.1:10000`, and `AZURE_STORAGE_USE_EMULATOR` would otherwise turn that mode on (found in T8, see `docs/spikes/001-findings.md`).
- DuckDB setup runs only through `configure_duckdb`. DuckDB's parser errors quote the failing SQL, and the secret statement holds the account key; the quote can start after `AccountKey=`, where redaction by name cannot see it (found in T9). The function raises `DuckDBSetupError` with a generic message and the original exception class name, `from None` and without keeping the original as context. It covers setup only, not later queries.
- DuckDB `delta_scan` locations go through `duckdb_location(uri)`: a `file:///` URI becomes the plain local path, because on Windows the `delta` extension cannot read the URI (found in T8); `az://` is unchanged.
- Azurite connection details come from `AZURITE_CONNECTION_STRING` (`Settings`); until week 6, `az://` access requires it and only accepts an `http://` endpoint.
- Prod (week 6): managed identity; same `az://` URIs.

## Credentials check (FR-2, AC-4, T12)
- One GET per source, no retries, 30 s timeout (raised from 10 s on 2026-12-02: the ENTSO-E endpoint answered an unauthenticated probe in 17.6 s, and the check timed out at 10 s in two of four real runs; EIA's HTTP 503 in the same runs was independent of the timeout). EIA: the `region-data` data endpoint with `length=1` for one fixed past hour of California ISO demand. ENTSO-E: actual total load (A65) for the Netherlands, for one fixed past hour.
- **OK:** HTTP 200 and the expected body. EIA: JSON with a `response` object and no top-level `error`; no rows required. ENTSO-E: root element `GL_MarketDocument`.
- **FAIL:** any other status (`rejected` for 401/403, `rate limited` for 429, `server error` for 5xx, `unexpected status` otherwise), a 200 with another body (`unexpected response`), an ENTSO-E `Acknowledgement_MarketDocument` (`authenticated, but acknowledgement returned`), or an error (`request failed (<httpx class>)`, `unexpected error (<class>)`). An invalid key (whitespace) is FAIL without a request.
- **MISSING:** the key is not set. No request is made, the other source is still checked, and the command fails.
- **Exit code:** 0 if every source is OK, otherwise 1. This matches the existing exit code for invalid configuration; there is no separate code for missing configuration (approved 2026-12-02).
- **Secrets:** both keys travel as query parameters and httpx errors can quote the URL. So `raise_for_status()` is never called; reasons hold only fixed text, the status code and exception class names, plus `ConfigError` messages, which name the variable without its value; every error is caught per source (a documented broad `except Exception`), so no Typer traceback is printed. Printed lines are not covered by log redaction, so the CLI also replaces each configured key's value with `[REDACTED]` before printing.
- Output: one line per source on stdout (`EIA: OK`, `ENTSO-E: FAIL - rejected (HTTP 401)`); one JSON log line per source on stderr, with `source`, `status` and `reason`.

## Key choices
| Choice | Pros | Cons | Decision |
|---|---|---|---|
| CLI: Typer vs Click vs argparse | Typer: type hints, less boilerplate, built on Click | One more dependency | Typer (approved) |
| HTTP mocking: respx | Explicit, fast, native to httpx | Hand-written responses | respx in 001; recorded + scrubbed fixtures in 002 |
| Spike as tests on production module vs `spikes/` scripts | Repeatable, CI-guarded, no half-finished code | More upfront rigour | Tests on production module |
| `az://` everywhere vs `abfss://` in prod | Same code path in tests and prod | Doesn't use ADLS-specific dfs features (not needed) | `az://` |
| Missing log context fields: omit vs null | Omit keeps logs compact, no ambiguity | Queries must handle missing keys | Omit |
| Test container management: `azure-storage-blob` vs hand-signed REST requests | Official client, no signing code of our own (delta-rs and DuckDB cannot create containers) | One more dependency, with transitive packages | `azure-storage-blob`, dev group only (approved) |
| `create_table` schema check: create on a throwaway local table vs list the forbidden types | Asks delta-rs itself, so new feature types are covered | Local temp I/O on every table creation | Throwaway table |
| Arrow test data: `arro3-core` (installed by deltalake) vs adding `pyarrow` | No new package | Tests import a transitive dependency; no timestamps from `datetime` | `arro3-core`, tests only (approved) |
| DuckDB dependency: dev group vs runtime | `storage` imports it to run the setup statements | Larger runtime install | Runtime since T9 (dev group until `src` imported it) |
| DuckDB setup errors: replace the whole error vs extend redaction patterns | Independent of DuckDB's message format and of the connection string order; also protects the exception text | DuckDB's diagnostic is lost: only the exception class name remains | Replace the error (approved) |
| DuckDB → Arrow in SQ-4: Arrow C stream read by `arro3-core` vs adding `pyarrow` | No new package; `DuckDBPyRelation` exports `__arrow_c_stream__` | Again a transitive dependency, tests only | C stream + `arro3-core` |
| SQ-4 split: round trip first, dbt local-only, dbt with `az://` in the gold spec vs everything in T11 | Answers the type question within the timebox; no credentials in 001's dbt profile | The dbt credential path is unproven until the gold spec | Split (approved 2026-12-01) |
| Credentials check: retries with `tenacity` vs one attempt | One attempt: fast, a flaky source shows as FAIL instead of being hidden | A transient error needs a manual rerun | One attempt, 30 s timeout (10 s timed out on ENTSO-E in two of four real runs; an unauthenticated probe took 17.6 s); `tenacity` comes with ingestion (spec 002) (approved 2026-12-02) |
| Missing key in `check-credentials`: skip the source vs MISSING and exit 1 | A missing key can never show as green (AC-4 needs both sources) | Reads "configured source" in FR-2 as every source | MISSING, exit 1, other source still checked (approved 2026-12-02) |
| ENTSO-E `Acknowledgement_MarketDocument` with HTTP 200: OK (authenticated) vs FAIL | OK always means that data came back | A token that works can show as FAIL if the fixed hour had no data | FAIL (approved 2026-12-02) |
| Unreachable Azurite: always skip vs fail in CI | Failing in CI stops a broken service from passing as green | Behaviour differs between local and CI | Skip locally, fail when `CI` is set (approved) |

## Spike test design
- SQ-1/SQ-5: create → append → MERGE (Arrow table, natural key); rerun MERGE; compare sorted tables and assert the rerun adds no commit and no data change. The MERGE updates matched rows only when a value differs (`IS DISTINCT FROM`); without that predicate delta-rs rewrites identical rows.
- SQ-2: DuckDB with `delta` + `azure` extensions; compare `delta_scan` result with delta-rs read, after a `MERGE`. A second test points the connection string at a dead port and expects the scan to fail.
- DuckDB redaction: a fake 88-character key at the end of the connection string and a syntax error after that string. A control test shows that raw DuckDB quotes the key; the test of `configure_duckdb` asserts it is absent from the exception text, the log and the console.
- SQ-3a: two processes append concurrently; assert both rows present, log versions contiguous.
- SQ-3b: two processes update the same key from the same read version; assert exactly one succeeds and the other raises a commit-conflict error.
- SQ-4, split into two tasks (scope change 2026-12-01):
  - T11a, without dbt: DuckDB SQL → Arrow (C stream, no pyarrow) → delta-rs MERGE into a local table from `create_table`, under a `UTC` and a non-UTC session `TimeZone`; assert values (UTC instant, microseconds, decimal extremes, NULLs, non-ASCII strings, `''` vs NULL), the Delta schema and protocol, and that a rerun writes nothing. Characterisation tests record the type mismatches delta-rs casts silently (decimal scale rounded, double into decimal, naive timestamp read as UTC) and those it rejects (overflow, NULL key). Result: the publish step (gold spec) must compare the source schema with the target before merging; casts alone would not catch a rounding. See `docs/spikes/001-findings.md`.
  - T11b, with dbt: **deferred to the gold spec**. No dbt runs in spec 001. See "Carried to the gold spec" and `docs/spikes/001-findings.md`, SQ-4.
  - Moved to the gold spec: dbt reading `az://`. Planned approach: a dbt-duckdb plugin whose `configure_connection(conn)` calls `configure_duckdb`, so the key is not in the profile; a test that it does not appear in dbt's console output, `logs/dbt.log` or `target/`.
- SQ-6: assert table protocol (min reader/writer versions, features) matches what the helper pins and that DuckDB reads it (local tables; Azurite is SQ-2).

## Carried to the gold spec
- **The publish step compares schemas before `MERGE`.** delta-rs 1.7.0 casts a source column of another type to the target type without any error, and the cast can change the value: a source `DECIMAL(10,3)` 12.345 merged into a `decimal(10,2)` column is stored as 12.35 (SQ-4, `test_delta_rs_silently_casts_a_mismatched_source`). So the publish step must compare the source Arrow schema with the target Delta schema and refuse to merge on any type difference (the time zone label of a timestamp excepted: it does not change the instant). dbt model contracts make gold models produce the exact types. Explicit casts are no substitute: a DuckDB cast to `DECIMAL(10,2)` rounds just as silently.
- dbt reading `az://`, with credentials through a dbt-duckdb plugin (see Spike test design, SQ-4).
- **dbt itself (T11b, deferred from 001).** The criterion "dbt model built from `delta_scan` through `dbtRunner`" was not verified in 001 (see `docs/spikes/001-findings.md`, SQ-4). The gold spec decides:
  - **The dbt-duckdb version.** The dbt-core 1.12.x line requires `dbt-core-experimental-parser`; the 1.11.x line conflicts with the approved `pathspec` 1.0.4. Choose a line, and get approval for its dependencies.
  - **The build-time download and CI network access.** `dbt-core-experimental-parser` (2.0.11 with dbt-duckdb 1.11.1) is a Rust binary of about 275 MB downloaded from github.com at build time, not hash-pinned in `uv.lock`. CI (and any image build) would need network access to GitHub at install time, and the binary would be unverified.
  - **Telemetry off:** `DO_NOT_TRACK=1` in the dbt configuration and the tests.
  - **The credentials hook:** dbt-duckdb's plugin `configure_connection(conn)` hook, confirmed present on 1.11.1, is the planned place to call `configure_duckdb`.

## Risks
- DuckDB's Azure/delta extensions with a custom endpoint (SQ-2) — most likely failure; fallback defined.
- Azurite vs ADLS concurrency semantics (SQ-3) — re-check in week 6.
- dbt-duckdb configures its own DuckDB connection, so `configure_duckdb` does not protect a secret passed through a dbt profile. Not exercised in 001 (dbt is deferred to the gold spec); moved to the gold spec, together with the `az://` dbt test.

## Related ADRs
0001, 0009, 0010, 0011 (amended: `az://` only), 0013.
