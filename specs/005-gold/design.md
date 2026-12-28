# 005 — Gold models and publish: Design

## Overview

`gridcarbon publish gold` checks that the silver tables exist, runs `dbt build` (dbt-duckdb, reading silver with `delta_scan`) into a temporary DuckDB database, conforms every gold result to its Delta schema, writes gold with delta-rs and records the run. `D-n`, `FR-n`, `AC-n` and `OQ-n` refer to `requirements.md` of this spec; `F-n` to `docs/spikes/005-dbt-findings.md`.

## Components & files

| Path | Responsibility | PR |
|---|---|---|
| `dbt/dbt_project.yml`, `profiles.yml` | Project; usage statistics off; one thread; `TimeZone = 'UTC'`; path of the database from the environment | 2 |
| `dbt/seeds/` | `energy_sources.csv`, `source_codes.csv`, `zones.csv` | 2 |
| `dbt/models/staging/` | One view per silver table over `delta_scan`, renaming only | 2 |
| `dbt/models/intermediate/` | Hourly series, completeness, hourly demand, price, weather | 2 |
| `dbt/models/gold/` | The four gold models, contracts and tests | 2 |
| `src/gridcarbon/dbt_plugin.py` | `configure_connection` → `storage.configure_duckdb` (D-10) | 2 |
| `src/gridcarbon/gold/build.py` | Silver locations (through `table_uri`), `dbtRunner`, result summary, closing dbt's connection (F-6) | 2 |
| `tests/tools/make_silver_lake.py` | Silver lakes for tests and CI: hand-written rows through the silver writers, or the recorded fixtures through the ingestion code | 2 |
| `src/gridcarbon/gold/schemas.py` | Delta schema and key of each gold table | 3 |
| `src/gridcarbon/gold/publish.py` | Conform, compare, write, count | 3 |
| `src/gridcarbon/delta_io.py` | `merge` gains delete-in-window; `replace_if_changed` for dimensions | 3 |
| `src/gridcarbon/ops.py` | `StreamCounts` gains `deleted` and `null_hours` (zone -> count), left out of the JSON when not set (`deleted`: `None`, so that gold writes 0) and when empty (`null_hours`) | 3 |
| `src/gridcarbon/cli.py` | `publish gold [--start] [--end]` | 3 |

The silver locations reach dbt as vars built by `storage.table_uri` and `duckdb_location`, so dbt holds no path (CLAUDE.md, "Storage is a URI"). The dbt project directory is `./dbt`, overridden by `GRIDCARBON_DBT_PROJECT_DIR`. No new dependency beyond D-8.

## Emission factors

gCO2eq/kWh, lifecycle, median. Every factor is from IPCC AR5 WG3 Annex III, Table A.III.2, p. 1335, except `oil`: IPCC SRREN Annex II, Table A.II.4, p. 982, 50th percentile (D-13).

| `energy_source` | Factor | Source row | Renewable | EIA codes | ENTSO-E codes |
|---|---|---|---|---|---|
| `coal` | 820 | Coal — PC | no | `COL` | `B02`, `B05` |
| `gas` | 490 | Gas — Combined Cycle | no | `NG` | `B04` |
| `biomass` | 230 | Biomass — dedicated | yes | — | `B01` |
| `geothermal` | 38 | Geothermal | yes | `GEO` | `B09` |
| `hydro` | 24 | Hydropower | yes | `WAT` | `B11`, `B12` |
| `nuclear` | 12 | Nuclear | no | `NUC` | `B14` |
| `solar` | 48 | Solar PV — utility | yes | `SUN`, `SNB` | `B16` |
| `wind_onshore` | 11 | Wind onshore | yes | `WND`, `WNB` | `B19` |
| `wind_offshore` | 12 | Wind offshore | yes | — | `B18` |
| `marine` | 17 | Ocean (pre-commercial) | yes | — | `B13` |
| `oil` | 840 | SRREN: Oil | no | `OIL` | `B06` |
| `coal_derived_gas` | — | none | no | — | `B03` |
| `oil_shale` | — | none | no | — | `B07` |
| `peat` | — | none | no | — | `B08` |
| `waste` | — | none | no | — | `B17` |
| `other_renewable` | — | none | yes | — | `B15` |
| `other` | — | none | no | `OTH` | `B20` |
| `unknown` | — | none | no | `UNK` | — |
| `storage` | excluded | — | no | `BAT`, `PS`, `UES`, `OES` | `B10`, `B25` |

The codes are those of the EIA "Energy Sources" reference table (all but the aggregate `SYS`) and `B01` to `B20` and `B25` of ENTSO-E code list 96. Any other code fails the build, `SYS` and `B26` upwards included.

## Data contracts

`ts` is `timestamp[us, tz=UTC]`; `NN` = not null. All tables unpartitioned, protocol 1/2.

### `gold/fct_zone_hourly` — key (`zone`, `hour_utc`)

A row exists for every zone-hour that has a generation, demand or price row in silver.

| Column | Type | Null |
|---|---|---|
| `zone`, `hour_utc` (keys) | string, ts | NN |
| `generation_mwh` | double | yes |
| `factor_coverage_pct` | double | yes |
| `carbon_intensity_g_per_kwh` | double | yes |
| `renewable_share_pct` | double | yes |
| `demand_mwh` | double | yes |
| `price_eur_per_mwh` | double | yes |
| `temperature_2m`, `wind_speed_10m`, `wind_speed_100m`, `shortwave_radiation`, `cloud_cover` | double | yes |
| `clean_cheap_window_score` | double | yes |
| `score_basis` | string | NN |
| `last_updated_at`, `last_run_id` | ts, string | NN, added at publish, not compared |

### `gold/fct_generation_hourly` — key (`zone`, `hour_utc`, `energy_source`)
`generation_mwh` (double, null when any series of that source is incomplete), `last_updated_at`, `last_run_id`. Storage rows are kept with their positive values for explanation; they are not part of any total.

### `gold/dim_zone` — key `zone`
`region` (`US`, `EU`), `source_system` (`eia`, `entsoe`), `price_sequence` (nullable: `1` DE-LU, empty FR and ES, null US).

### `gold/dim_energy_source` — key `energy_source`
`factor_g_per_kwh` (nullable), `factor_source`, `factor_table`, `factor_row`, `factor_statistic`, `factor_page` (nullable), `is_renewable`, `is_storage`.

### Tests
The staging-code relationship is a test of our own (`known_code`) that raises, so that the build result names the unmapped code (AC-2). `not_null` and `unique` on keys (a combination test on composite keys, written here: no `dbt_utils`); `relationships` from facts to dimensions and from staging codes to `source_codes` (severity error); `accepted_values` for `zone`, `region`, `score_basis`, `units`; ranges: intensity 0 to 1000, shares and coverage 0 to 100, score 0 to 1, generation and demand ≥ 0. Price has no range: negative prices are real.

## Models

A zone-hour is made by a `fuel_type_hourly` or `generation_by_type` row, a realised `D` row, an `actual_load` row or a price row of the zone's sequence; `DF`, `NG` and other sequences make none. `stg_eia__interchange_hourly` is disabled when its table is missing (it is not required and no gold model reads it). `int_zone_hours.is_incomplete` is `covered < expected`: an hour of a day with no generation series has no generation but is not counted (D-18, known limitation).

1. **Series hours.** For each (zone, code, [direction,] resolution, hour): count of intervals and mean. Full means 3600 / resolution intervals. The finest full resolution wins (D-4).
2. **ENTSO-E code hour.** Both directions together: covered when the intervals of `generation` and `consumption` at one resolution make up the hour; generation = sum of the generation intervals / intervals per hour (D-18).
3. **EIA code hour.** One row per (respondent, fueltype, hour); `null` value = not covered; negative → 0 (D-15).
4. **Expected series.** Distinct non-storage codes per (zone, UTC day). Hour complete ⇔ covered expected codes = expected codes (D-18). Storage codes are never expected.
5. **Zone hour.** Aggregates over non-storage sources; demand, price and weather joined on (zone, hour).
6. **Score.** A window over `range between interval 719 hours preceding and current row` per zone (D-21).

## Publish flow

```text
CLI: run_id, settings, window
 └─ required silver tables exist? ──no──> pipeline_runs: failed
     └─ pipeline_runs: running
         1. dbt build into a new temporary database   ──fail──> failed, nothing written
         2. close dbt's connection (F-6); open with TimeZone = 'UTC'
         3. for every model: read (PyCapsule → arro3), filter to the window,
            compare names, order and types with the Delta schema, check NN columns
                                                       ──differs──> failed, nothing written
         4. check every existing gold table, then create the missing ones (mismatch ──> failed)
         5. dimensions, then facts
         └─ pipeline_runs: succeeded | failed
```

Required silver tables: `eia/region_hourly`, `eia/fuel_type_hourly`, `entsoe/actual_load`, `entsoe/generation_by_type`, `entsoe/day_ahead_price`, `openmeteo/weather_hourly`.

`ops.pipeline_runs`: `source` `gold`, `command` `publish gold`, `mode` `backfill` with a window and `regular` without; one `route_counts` entry per gold table; that of `fct_zone_hourly` holds `null_hours`, the zone-hours of the window whose generation is `null` under D-18, per zone.

**Conform (F-5).** DuckDB exports every column as nullable. After the names, order and types match and no NN column holds a null, the Arrow table is rebuilt with the Delta schema (`arrow.table_from`). Models cast every column, so no `decimal128` reaches this step.

**Atomicity.** Delta has no transaction over several tables. All checks run before the first write; a failure during the writes can leave some tables newer than others, and a rerun converges.

## Idempotency & reprocessing

- Facts: `MERGE` on the key, update when `any_distinct` of the value columns (`last_updated_at` and `last_run_id` left out), delete target rows of the window that the build lacks (D-22). One operation per table: the window ends up exactly as built, and unchanged rows are not rewritten, so unchanged input adds no commit.
- Determinism: D-19. The one input that is not silver is the build time, which only decides which weather hours have ended (D-23).
- Dimensions: overwritten only when the rows differ.
- Gold can be dropped and rebuilt from silver.

## CI and extensions

The `integration` job runs the tests, which build from hand-written and fixture lakes (local and Azurite), and then one explicit step: `make_silver_lake.py` ingests the recorded fixtures into a local lake and runs `dbt build` on it, so no new job or action. The fixtures of the three sources are of different dates; the mocked weather answers hour `t` with the values recorded for `t` + 3 days. The job downloads `delta` and `azure` as it already does (F-7); caching them is not added until the download proves slow or flaky. A production image must install both at build time (ADR-0004 note).

## Trade-offs

| Option | Pros | Cons | Decision |
|---|---|---|---|
| Full build of all of silver vs incremental models | Simple, deterministic, the score has its history | Time and memory grow with history | Full build; revisit at the backfill |
| `publish` runs dbt vs two commands | Cannot publish stale or untested data | One command does two things | Runs dbt (D-20) |
| Zone-hour `null` on a missing series vs intensity over what arrived | No silently skewed numbers | Fewer hours with a value, mostly the latest | `null` (D-18) |
| No factor vs proxy factors | Every number traces to a published row | Intensity leaves some generation out | No factor, coverage published; oil from SRREN (D-13) |
| `delta_scan` vs dbt `delta` plugin | No pyarrow | Paths passed as vars | `delta_scan` (D-10) |
| One wide fact vs one fact per metric | One join-free table answers the question | Null-heavy for US price | Wide, plus generation by source |

## Testing strategy

| AC | Type | What proves it |
|---|---|---|
| AC-1 | Unit | Seed file against the table above |
| AC-2 to AC-12 | Integration (local) | `dbt build` over hand-written silver rows, one case per rule, values computed by hand |
| AC-13 to AC-18 | Integration (local, Azurite) | `publish gold` end to end, twice, with revisions and injected failures |
| AC-19 | Integration (Azurite) | Key search over everything written; log capture |
| AC-20 | CI | The integration job |
| AC-21 | Manual | `docs/sources.md` |

Tests show our code's behaviour on invented data, not that the factors or the DE-LU rule are right.

## Open questions

See `requirements.md` section 6.

## Related ADRs

0001, 0004, 0005, 0009, 0010, 0011. No new ADR is proposed.
