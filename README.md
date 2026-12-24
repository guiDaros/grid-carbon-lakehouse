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

## Gold build

The dbt project in `dbt/` builds the hourly gold models from silver (spec 005). Publishing them
to Delta is not implemented yet. To build from the recorded fixtures, with no API call:

```bash
uv run python tests/tools/make_silver_lake.py data/fixture-lake data/fixture-gold
```

The result is `data/fixture-gold/gold.duckdb`. The first run on a machine downloads the DuckDB
`delta` extension (and `azure` for an `az://` lake) into `~/.duckdb/extensions/`; later runs need
no network. US and EU `clean_cheap_window_score` values are not comparable.

## Future
Ideas deliberately left out of scope are listed here.
- Rebuild silver from bronze.
- Weather from several weighted points per zone, instead of one representative point (specs/004, D-1).
- Per-series freshness over silver, to detect series that stop publishing (required in the orchestration spec).
- Consumption-based carbon intensity, using ENTSO-E cross-border flows (`A11`).
- Audited coverage override for long upstream outages (until then, [`docs/runbook.md`](docs/runbook.md) says what can and cannot be done today).
