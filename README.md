# grid-carbon-lakehouse

Production-grade Azure lakehouse that ingests hourly US (EIA-930) and European (ENTSO-E) grid data plus weather to answer: **where and when is electricity cleanest and cheapest — and what explains it?**

> 🚧 Work in progress. Design: [`docs/design-doc.md`](docs/design-doc.md) · Decisions: [`docs/adr/`](docs/adr/) · Current work: [`specs/`](specs/)

**Stack:** Python · SQL · Delta Lake (delta-rs) · DuckDB · dbt · Airflow · Azure (ADLS Gen2, Container Apps Jobs) · Terraform · GitHub Actions · MCP

## EIA ingestion
Hourly US grid data (demand, forecast, net generation, generation by fuel, interchange) for CISO and ERCO, into bronze and silver. Set `EIA_API_KEY` and `GRIDCARBON_STORAGE_URI` (see [`.env.example`](.env.example)), then:

```bash
uv sync
# backfill: UTC, exact hours, [start, end); needed before the first regular run
uv run gridcarbon ingest eia --start 2026-01-01T00:00Z --end 2026-01-02T00:00Z
# regular run: at least the last 72 hours, plus the forecast 72 hours ahead
uv run gridcarbon ingest eia
```

Delta tables land under the storage root: `bronze/eia/` (raw payloads), `silver/eia/` (`region_hourly`, `fuel_type_hourly`, `interchange_hourly`), `quarantine/eia/` (rejected records) and `ops/` (`pipeline_runs`, `watermarks`).

Known limitations:
- Rows deleted upstream stay in silver.
- Data published more than 72 hours late is missed by regular runs; a backfill recovers it.
- A series or respondent that stops publishing is not detected.
- The period and sign conventions of interchange data are not verified.
- Run one ingestion at a time; concurrent runs are not supported.

## ENTSO-E ingestion
Hourly European grid data for DE-LU, FR and ES: actual generation per production type (`A75`), actual total load (`A65`) and day-ahead prices (`A44`), into bronze and silver at the source's native resolution (15 minutes today; hourly values are a gold concern). Set `ENTSOE_API_TOKEN` and `GRIDCARBON_STORAGE_URI` (see [`.env.example`](.env.example)), then:

```bash
# backfill: UTC, exact hours, [start, end); needed before the first regular run
uv run gridcarbon ingest entsoe --start 2026-12-01T00:00Z --end 2026-12-02T00:00Z
# regular run: at least the last 72 hours, plus day-ahead prices up to 48 hours ahead
uv run gridcarbon ingest entsoe
```

Delta tables land under the storage root: `bronze/entsoe/`, `silver/entsoe/` and `quarantine/entsoe/` (each with `actual_load`, `generation_by_type`, `day_ahead_price`) and `ops/` (`pipeline_runs`, `watermarks`, shared with EIA). Raw XML is stored as received in bronze.

Known limitations:
- A wrong EIC code answers like "no data". A regular run fails at the end naming the empty (dataset, zone); a backfill succeeds, writes nothing and records the pair under `empty_zones` in `ops.pipeline_runs`.
- An upstream outage that covers a whole 7-day chunk stalls that pair's coverage; see [`docs/runbook.md`](docs/runbook.md).
- An hour published again at another resolution keeps both versions in silver; gold must pick the finest.
- DE-LU day-ahead prices have two different series per interval (`sequence` 1 and 2); both are kept and gold must choose.
- Rows deleted upstream stay in silver; data published more than 72 hours late is missed by regular runs (a backfill recovers it).
- Run one ingestion at a time; concurrent runs are not supported.

Licence: ENTSO-E's terms of use for re-use of these three datasets are not confirmed (see [`docs/sources.md`](docs/sources.md), OQ-13). Raw ENTSO-E responses are therefore never committed; the test fixtures in `tests/fixtures/entsoe/` keep the original structure but hold synthetic values. Read the current terms and cite the source before anything built on this data is published.

## Weather ingestion
Hourly weather for CISO, ERCO, DE-LU, FR and ES (`temperature_2m`, `wind_speed_10m`, `wind_speed_100m`, `shortwave_radiation`, `cloud_cover`), one representative point per zone, into bronze and silver ([spec 004](specs/004-openmeteo-ingestion/requirements.md)). No API key; set `GRIDCARBON_STORAGE_URI`, then:

```bash
# backfill: UTC, exact hours, [start, end), --start not before 2022-01-01; needed before the first regular run
uv run gridcarbon ingest openmeteo --start 2026-12-01T00:00Z --end 2026-12-02T00:00Z
# regular run: at least the last 72 hours, plus the forecast 48 hours ahead
uv run gridcarbon ingest openmeteo
```

Delta tables land under the storage root: `bronze/openmeteo/weather_hourly_pages/` (raw JSON), `silver/openmeteo/weather_hourly/` (one row per zone and hour), `quarantine/openmeteo/weather_hourly/` and `ops/` (shared).

Known limitations:
- Every value is weather model output, not a measurement, and future hours are forecasts.
- One point does not represent a whole zone.
- The model mix (`best_match`) is not pinned and can change, so a long series is not homogeneous.
- Silver does not say whether a value was a forecast when written; `revision_count` counts forecast updates too.
- A backfill over hours a regular run wrote overwrites them with the other endpoint's values.
- An hour with any missing variable is not stored (counted as `skipped_hours` in `ops.pipeline_runs`).
- A chunk with no data never advances a watermark; missing hours at the end of a window with data are marked covered.
- A wrong coordinate is not detected.
- Run one ingestion at a time; concurrent runs are not supported.

Weather data by [Open-Meteo.com](https://open-meteo.com/), licensed [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), used here non-commercially. Changes: silver holds values converted to typed rows, with radiation moved to the start of the hour it covers. Anything that displays this data must show the link. The responses in `tests/fixtures/openmeteo/` are committed as received.

## Gold: build and publish
The dbt project in `dbt/` builds hourly gold models from silver, and `publish gold` writes them to Delta ([spec 005](specs/005-gold/requirements.md)). All six silver tables of the three sources must exist. Set `GRIDCARBON_STORAGE_URI`, then, from the repository root (or set `GRIDCARBON_DBT_PROJECT_DIR`):

```bash
uv run gridcarbon publish gold   # every hour
# only the hours of [start, end): UTC, exact hours, both flags or neither
uv run gridcarbon publish gold --start 2026-01-01T00:00Z --end 2026-01-02T00:00Z
```

`publish gold` runs `dbt build` into a temporary database and writes nothing unless every model and test passes. It always builds from all of silver; `--start` / `--end` only choose the hours written. Inside them gold ends up exactly as built: rows the build no longer has are deleted, and unchanged rows are not rewritten, so publishing unchanged silver adds no commit. Each run has a row in `ops.pipeline_runs`, with rows inserted, updated and deleted per table and the incomplete hours per zone. Exit codes are those of the ingest commands (0, 1, 2 for a usage error, 130).

| Table under `gold/` | One row per | Content |
|---|---|---|
| `fct_zone_hourly` | zone, hour | generation, carbon intensity, renewable share, factor coverage, demand, day-ahead price (EU), weather, `clean_cheap_window_score` and its basis |
| `fct_generation_hourly` | zone, hour, energy source | generation (storage kept for explanation, part of no total) |
| `dim_zone` | zone | region, source system, price sequence |
| `dim_energy_source` | energy source | emission factor with its reference, renewable and storage flags |

To build from the recorded fixtures, with no API call:

```bash
uv run python tests/tools/make_silver_lake.py data/fixture-lake data/fixture-gold
```

The first run on a machine downloads the DuckDB `delta` and `icu` extensions (and `azure` for an `az://` lake) into `~/.duckdb/extensions/`; later runs need no network.

Known limitations:
- **US and EU `clean_cheap_window_score` values are not comparable:** US uses carbon only, EU carbon and price. A score is a rank within one zone over its trailing 30 days, so it does not compare zones either.
- Carbon intensity is production-based: it says nothing about imported electricity. Factors are global lifecycle medians.
- Some codes have no factor; intensity covers the rest, and `factor_coverage_pct` says how much that is. CISO's coverage fell to 72% in some hours of the real run.
- CISO factor coverage drops in evening hours because of large OTH generation; whether OTH is battery discharge is not verified.
- Storage discharge is left out. An hour missing any expected series has no generation, intensity or share; nothing is imputed.
- A source with no data for a zone during a whole UTC day is not detected, and those hours are not counted as incomplete.
- Recent US fuel data lags by about a day, so recent hours can have demand and no intensity.
- Weather for a past hour can still be a forecast value, if no run re-pulled that hour after it passed.
- Delta has no transaction over several tables: a failure while writing can leave some gold tables newer than others. Rerun the command.
- Every publish rebuilds from all of silver; time and memory grow with history (not measured beyond a few days).
- Gold stays on your machine: publication and licences are not decided.

## Hourly run and operations
One command does a scheduled run ([spec 006](specs/006-orchestration/requirements.md)). Each source needs one backfill first.

```bash
uv run gridcarbon run hourly               # reap stale runs, ingest the three sources, publish gold
uv run gridcarbon ops check-freshness      # JSON per series; exit 4 if any is stale or has no data
uv run gridcarbon ops reap-stale-runs      # mark runs a killed process left 'running' as 'abandoned'
```

A step that fails does not stop the others. Every command that writes holds one lock per lake, so a manual run cannot overlap a scheduled one: the second exits 3 at once. Exit codes: 0 success, 1 failure, 2 usage error, 3 lock held, 4 not fresh, 130 interrupted. Freshness SLAs are proposed values. With `GRIDCARBON_ALERT_WEBHOOK_URL` set, `run hourly` alerts a Discord channel on failed steps, stale series, abandoned runs and repeated lock contention (`gridcarbon ops send-test-alert` checks it). Procedures: [`docs/runbook.md`](docs/runbook.md).

## Run locally with Airflow
Airflow 3 in its own image schedules `gridcarbon run hourly` on a lake in Azurite ([spec 006](specs/006-orchestration/requirements.md)). Local use only: in production the same command runs as a Container Apps Job. You need Docker, `uv`, and `EIA_API_KEY` and `ENTSOE_API_TOKEN` **exported in your shell** (`.env` is not read).

```bash
make up      # Azurite + Airflow; UI on http://localhost:8080, no login
make demo    # up, backfill the last 72 h, run the DAG once, show freshness and gold row counts
make down    # stop; the lake is kept
make clean   # stop and delete the local lake
```

Without `make` (e.g. Windows), the same commands:

```bash
uv run python scripts/local_airflow.py up
uv run python scripts/local_airflow.py demo
uv run python scripts/local_airflow.py down
uv run python scripts/local_airflow.py clean
```

The DAG is paused after `up` and after `demo`; unpause it in the UI to run it every hour (minute 17). The first build downloads the image, the Python packages and DuckDB's extensions; runs download none of them. If `GRIDCARBON_ALERT_WEBHOOK_URL` is exported, `up` passes it on and the runs alert; `demo` never alerts. Keys are passed as container environment variables, so `docker inspect` and `docker compose config` show them: do not paste their output anywhere.

## Future
Ideas deliberately left out of scope are listed here.
- Rebuild silver from bronze.
- Weather from several weighted points per zone, instead of one representative point (specs/004, D-1).
- Consumption-based carbon intensity, using ENTSO-E cross-border flows (`A11`).
- Audited coverage override for long upstream outages (until then, [`docs/runbook.md`](docs/runbook.md) says what can and cannot be done today).
