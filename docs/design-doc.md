# Grid Carbon Lakehouse — Design Doc (v0)

> Status: v0 — enough to start spec 001. Expanded as specs land.

## 1. Problem
Electricity is cleaner and cheaper at some hours and places than others. Grid data that shows this is public but scattered across operators, formats (JSON/XML), resolutions (15/60 min), time zones and revisions. This project builds a reliable, low-cost pipeline that answers: **where and when is electricity cleanest and cheapest — and what explains it?**

## 2. Requirements (summary)
- Hourly ingestion of EIA-930 (US), ENTSO-E (Europe) and Open-Meteo (weather).
- Freshness SLA: generation/load available in gold ≤ 3 h after the source publishes it.
- Idempotent runs and backfills for any time window; revised source data applied without duplicates.
- Data quality gates before gold; auditable run history.
- Cloud cost ≤ US$5/month.

## 3. Architecture
Batch lakehouse (bronze → silver → gold) on Delta Lake. Python CLI (`gridcarbon`) holds all logic; Airflow (local) and Azure Container Apps Jobs (prod) only call CLI commands. delta-rs is the only Delta writer; DuckDB/dbt read and transform. See `docs/adr/`.

## 4. Storage layout
Root = `GRIDCARBON_STORAGE_URI` (local path or `az://<container>/<prefix>`). Tables are discovered by path (no catalog, ADR-0001). Only `gridcarbon.storage.table_uri()` builds these paths.

```
<root>/
├── bronze/<source>/<dataset>/        # raw payloads + ingestion metadata, append-only
│     e.g. bronze/eia/region_data_pages/, bronze/entsoe/actual_load/
├── silver/<source>/<dataset>/        # typed, UTC, deduplicated, MERGE on natural key
│     e.g. silver/eia/region_hourly/, silver/entsoe/generation_by_type/
├── gold/<model>/                     # published dbt models
│     fct_zone_hourly/, fct_generation_hourly/, dim_zone/, dim_energy_source/
├── quarantine/<source>/<dataset>/    # records that failed validation
└── ops/
      ├── pipeline_runs/
      ├── watermarks/                 # coverage: one row per (source, route, respondent)
      └── dq_results/
```

Naming: `snake_case`; `<source>` ∈ {`eia`, `entsoe`, `openmeteo`}. Partitioning decided per table in its spec (default: none until volume justifies it).

Datasets: `eia` has `region_hourly`, `fuel_type_hourly` and `interchange_hourly` in silver (bronze `region_data_pages` and others, per spec 002); `entsoe` has `actual_load`, `generation_by_type` and `day_ahead_price` in bronze, silver and quarantine (spec 003); `openmeteo` has `weather_hourly` (bronze `weather_hourly_pages`; spec 004).

**Gold** (spec 005; columns in `specs/005-gold/design.md`). `gridcarbon publish gold` checks the silver tables, runs `dbt build` into a temporary DuckDB database, conforms each result to its Delta schema, checks every existing gold table and only then writes with delta-rs. Facts are written with `MERGE`, deleting the rows of the published window that the build lacks; dimensions are overwritten only when their content changed. Unchanged silver adds no commit. There is no transaction over the four tables: a rerun converges. Gold can be dropped and rebuilt from silver.

| Table | Key | Content |
|---|---|---|
| `fct_zone_hourly` | `zone`, `hour_utc` | generation, intensity, renewable share, factor coverage, demand, price (EU), weather, score |
| `fct_generation_hourly` | `zone`, `hour_utc`, `energy_source` | generation per energy source |
| `dim_zone` | `zone` | region, source system, price sequence |
| `dim_energy_source` | `energy_source` | emission factor and reference, renewable and storage flags |

**Orchestration** (spec 006). `gridcarbon run hourly` ingests the three sources and publishes gold; a failed step does not stop the others, and each step's row in `ops/pipeline_runs` points to the hourly run's (`parent_run_id`). Every writing command holds one lock per lake, `<root>/ops/run.lock` (an OS lock locally, a 60 s blob lease on `az://`; ADR-0014). Rows a killed process left `running` are marked `abandoned`. Airflow (local) and the cloud job only call these commands.

Locally, Compose runs Azurite and Airflow 3 (`standalone`, SQLite) from the official image plus a second Python environment holding `gridcarbon`, so the two share no package. One DAG, `gridcarbon_hourly` (minute 17, no catchup, one active run, no retries, 50 min timeout), runs `gridcarbon run hourly`: exit 3 skips the task, any other non-zero exit fails it. The lake is `az://`, so local runs take the blob lease as production will. A silent scheduler is not detected yet: the Azure deployment adds a Monitor alert on failed or missing job executions (006 D-31).

## 5. Time semantics
- All stored timestamps are UTC, timezone-aware.
- Windows are half-open `[start, end)`. Each source adapter converts to the source's own convention (e.g. inclusive/exclusive end) — documented in `docs/sources.md`.
- A watermark records **coverage**, not values: one per realised stream (source, route, respondent), holding `covered_through`, the start of the last hour fetched and merged. It advances only over contiguous coverage and never moves backwards. Forecast requests have no watermark, because EIA forecasts carry future timestamps (specs/002, D-38).
- Silver keeps each source's native resolution: ENTSO-E rows carry `period_start_utc` and a `resolution` column (`PT15M`, `PT30M`, `PT60M`) that is part of the key; nothing is aggregated in silver. Hourly values are computed in gold, which uses the finest resolution that fully covers an hour (specs/003 D-9, D-20). EIA data is hourly; its `period` is hour-ending and silver stores the hour start (specs/002 D-28).
- Weather rows: `period_start_utc` is the hour described. Temperature, wind and cloud cover are the value at that instant; `shortwave_radiation` is the mean over the hour starting there. Future hours are forecasts (specs/004 D-9).
- Revisions and late data: see ADR-0005.
- Coverage does not tell whether a series still publishes. That is per-series freshness over silver: `gridcarbon ops check-freshness` (specs/006; SLAs proposed). `run hourly` alerts on it, on failed steps, reaped runs and repeated lock contention, through a Discord webhook, de-duplicated in `ops/alerts`.

- Gold `clean_cheap_window_score` is a percentile rank within one zone over its trailing 30 days. US scores use carbon only, EU scores carbon and price: **the two are not comparable**, and neither compares zones (specs/005 D-21).

## 6. Open items
- Spike results (spec 001) may amend storage access (ADR-0009/0011).
- Data model detail: `specs/005-gold/`.
- Publication of gold and the licence questions (ENTSO-E re-use, Open-Meteo CC BY): with the dashboard spec (005 D-12).
- `dim_time` with local time: not built. To be requested by the dashboard spec (005 OQ-7).
- Low `factor_coverage_pct`: the intensity is kept and the coverage published, with no threshold for now (005 D-25).
- A full build of all of silver per publish: revisit at the backfill of history.
