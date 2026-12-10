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

## Future
Ideas deliberately left out of scope are listed here.
- Rebuild silver from bronze.
- Per-series freshness over silver, to detect series that stop publishing (required in the orchestration spec).
- Consumption-based carbon intensity, using ENTSO-E cross-border flows (`A11`).
- Audited coverage override for long upstream outages (until then, a runbook note will describe the manual procedure).
