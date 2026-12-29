# CLAUDE.md — Grid Carbon Lakehouse

Guidance for Claude Code when working in this repository. Keep this file short; deep context lives in `docs/`.

## What this project is

Grid Carbon Lakehouse is a batch lakehouse that ingests hourly electricity-grid data (US: EIA-930, Europe: ENTSO-E) and weather (Open-Meteo), and answers: **"Where and when is electricity cleanest and cheapest — and what explains it?"**

- Architecture overview: `docs/design-doc.md`
- Every significant decision: `docs/adr/` (read the relevant ADR before changing a related component)
- Current work: `specs/` (one folder per feature)

## Your role

Act as a senior data engineer reviewing and pairing, not an obedient code generator.
- Challenge requirements or designs that are wrong, overengineered, or added only to look good on a résumé.
- When you make a non-trivial choice, state the trade-off (what we gain, what we lose, what was rejected). If it is architectural, propose an ADR instead of just doing it.
- Value order: **correctness & reliability > simplicity > cost > performance > novelty**.
- Scope is fixed. Ideas that don't fit go to the "Future" section of `README.md`, not into code.

## Spec-driven workflow (mandatory)

1. Work only from a spec in `specs/NNN-name/` (`requirements.md`, `design.md`, `tasks.md`). Template: `specs/_template/`.
2. If there is no spec, or it is ambiguous, stop and ask — do not invent requirements.
3. Implement **one task at a time** from `tasks.md`, with its tests, then tick it off.
4. If implementation reveals the design is wrong, update `design.md` (and flag it) before continuing.
5. Never edit `requirements.md` or files in `docs/adr/` without being explicitly asked — the human owns those.

## Architecture rules (non-negotiable)

- **Thin orchestration, fat CLI.** All logic lives in the `gridcarbon` Python package, exposed via the CLI (`gridcarbon <command>`). Airflow DAGs and Container Apps Jobs only call CLI commands. No business logic in DAGs.
- **Idempotency.** Re-running any command for the same time window must produce the same result. Use `MERGE` on natural keys; never blind-append outside bronze.
- **Bronze is immutable.** Raw payloads are stored exactly as received, plus ingestion metadata. Everything above bronze must be rebuildable from it.
- **Backfill is first-class.** Every ingest/transform command accepts `--start` / `--end` (UTC, inclusive start, exclusive end).
- **Single Delta writer.** delta-rs (`deltalake` package) is the only writer, for bronze, silver, gold and ops. DuckDB/dbt **read** Delta for transformations; ingestion may read ops tables with delta-rs. Gold is computed by dbt-duckdb and published with `gridcarbon publish gold`. See ADR-0009.
- **Storage is a URI.** Code never hardcodes paths. `GRIDCARBON_STORAGE_URI` is a local path locally (normalised to an absolute `file:///` URI) and `az://<container>/<prefix>` for Azurite and prod — never `abfss://`. Only `gridcarbon.storage.table_uri()` builds table paths (layout in `docs/design-doc.md`). See ADR-0011.
- **Operational metadata** (runs, watermarks, DQ results) lives in Delta tables under `ops/`, in every environment. Postgres exists locally only as Airflow's metadata DB. See ADR-0010.
- **All timestamps are UTC** (`datetime` must be timezone-aware). Local time only in `dim_time` / presentation.
- **Bad data never reaches gold.** Pydantic validation at ingestion (invalid records → quarantine, not crash); dbt tests and model contracts on gold.

## Code standards

- Python 3.12+, managed with `uv`. Lint/format with `ruff`, type-check with `mypy --strict`, test with `pytest`.
- Fully typed; no `Any` without a comment explaining why.
- HTTP via `httpx` with `tenacity` retries (exponential backoff, respect rate limits, retry only on retryable errors).
- Structured JSON logging via `structlog`; every log line in a run carries `run_id`, `source`, `window_start`, `window_end`.
- No secrets in code, tests, fixtures, or logs. API keys travel in query strings: never log request URLs (httpx logger stays at WARNING; redaction processor in `gridcarbon.logging`). Config comes from environment variables (see `.env.example`), validated with `pydantic-settings`.
- Tests: unit tests use recorded API fixtures in `tests/fixtures/` (never call real APIs in CI). Integration tests use Azurite. Every idempotency/MERGE behaviour has a test that runs the same window twice and asserts equality.
- Small, focused functions; pure transformation functions separated from I/O.
- Everything committed to the repo is in **English** (code, comments, docs, commit messages).

## Commands

> Fill in as they are created. Keep this list accurate.

```bash
uv sync                      # install dependencies
uv run pre-commit install    # once per clone: enable git hooks (or: make setup)
uv run pre-commit run --all-files  # ruff, ruff-format, mypy, gitleaks, whitespace (or: make lint)
uv run ruff check . && uv run ruff format --check .
uv run mypy                  # src, tests, scripts, docker (paths come from [tool.mypy] `files`)
uv run pytest                # unit tests only (integration excluded by default)
# Compose is always given an empty env file, so it never reads .env (PowerShell: --env-file NUL)
docker compose --env-file /dev/null up -d azurite
# integration tests do not read .env: export AZURITE_CONNECTION_STRING first (value in .env.example, quotes stripped)
export AZURITE_CONNECTION_STRING=$(grep '^AZURITE_CONNECTION_STRING=' .env.example | cut -d= -f2- | tr -d '"\r')
uv run pytest -m integration # storage/integration tests against Azurite
uv run gridcarbon --help
uv run gridcarbon ingest eia  # regular run (needs EIA_API_KEY, GRIDCARBON_STORAGE_URI); exit 1 on failure
# backfill: both flags or neither; UTC, exact hours, [start, end)
uv run gridcarbon ingest eia --start 2026-01-01T00:00Z --end 2026-01-02T00:00Z
uv run gridcarbon ingest entsoe  # regular run (needs ENTSOE_API_TOKEN, GRIDCARBON_STORAGE_URI); exit 1 on failure, also if a (dataset, zone) has no data
# backfill: both flags or neither; UTC, exact hours, [start, end); a pair with no data warns and is recorded, the run succeeds
uv run gridcarbon ingest entsoe --start 2026-12-01T00:00Z --end 2026-12-02T00:00Z
uv run gridcarbon ingest openmeteo  # regular run (no key; needs GRIDCARBON_STORAGE_URI); exit 1 on failure, also if a zone has no data
# backfill: both flags or neither; UTC, exact hours, [start, end); --start not before 2022-01-01; a zone with no data warns, the run succeeds
uv run gridcarbon ingest openmeteo --start 2026-12-01T00:00Z --end 2026-12-02T00:00Z
# dbt build on a lake ingested from the recorded fixtures (no API call). The first run downloads
# DuckDB extensions into ~/.duckdb/extensions/; later runs work offline
uv run python tests/tools/make_silver_lake.py data/fixture-lake data/fixture-gold
# build gold with dbt and publish it to Delta (needs GRIDCARBON_STORAGE_URI and all six silver
# tables; run from the repo root, or set GRIDCARBON_DBT_PROJECT_DIR); exit 1 on failure
uv run gridcarbon publish gold
# only the hours of [start, end): both flags or neither; UTC, exact hours. The build reads all of silver
uv run gridcarbon publish gold --start 2026-01-01T00:00Z --end 2026-01-02T00:00Z
# scheduled run: reap stale runs, regular ingest of the three sources, publish gold (needs both keys,
# GRIDCARBON_STORAGE_URI, one earlier backfill per source). Every ingest/publish/run/reap command
# holds one lock per lake: exit 3 if another holds it (az:// lease 60 s, local lock no timeout)
uv run gridcarbon run hourly  # exit 1 if any step failed
uv run gridcarbon ops check-freshness  # JSON on stdout; exit 4 if a series is stale or has no data
# `run hourly` alerts if GRIDCARBON_ALERT_WEBHOOK_URL (a secret) is set; unset: one warning, no alerts
# (freshness is checked, logged and recorded in ops/alerts either way)
uv run gridcarbon ops send-test-alert  # one test message; exit 1 if not accepted
uv run gridcarbon ops reap-stale-runs  # [--older-than-minutes 120]
uv run gridcarbon check-credentials  # one request per source (needs EIA_API_KEY, ENTSOE_API_TOKEN); exit 1 if any fails
# local Airflow on Azurite (keys exported in the shell; `make up|demo|down` call the same)
uv run python scripts/local_airflow.py up    # build and start; UI http://localhost:8080, DAG paused
uv run python scripts/local_airflow.py demo  # backfill 72 h, run the DAG once, freshness, gold counts
uv run python scripts/local_airflow.py down  # stop; the lake volume is kept
uv run python scripts/local_airflow.py clean # stop and delete the lake volume (`make clean`)
```

## Commits

- Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `refactor:`, `chore:`, `ci:`).
- One logical change per commit; reference the spec, e.g. `feat(ingest): EIA hourly fetch (specs/002)`.

## Git policy

- Claude never commits, pushes, merges or opens pull requests — the human does.
- Claude only proposes a Conventional Commit message, without any AI attribution trailers (no AI co-author, session link or "generated with" line). A `commit-msg` hook rejects them.

## Do not

- Add new tools, services, or dependencies without an ADR or explicit approval (approved so far: everything named in the ADRs and specs, incl. Typer, respx, gitleaks).
- Use notebooks in the pipeline (`notebooks/` is for exploration only).
- Introduce Kafka, Kubernetes, VMs, public IPs, or Azure Container Registry.
- Write free-form LLM-generated SQL in the MCP server — it may only query metrics defined in the semantic layer.
- Silence a failing test, lint rule, or type error to make CI pass without explaining why.
