# 005 — Gold models and publish: Requirements

## 1. Goal and scope

Turn the silver tables of specs 002, 003 and 004 into tested hourly gold tables that answer where and when electricity is cleanest and cheapest, and what explains it. Publishing the same silver data twice must give the same gold.

**In scope**
- Zones CISO, ERCO (US), DE-LU, FR and ES (EU).
- A dbt-duckdb project: seeds (emission factors, code mapping, zones), staging, intermediate and gold models, tests and contracts.
- Per zone and hour: production-based carbon intensity, renewable share, demand, day-ahead price (EU), weather and `clean_cheap_window_score`.
- `gridcarbon publish gold`: `dbt build`, schema comparison, `MERGE` into gold with delta-rs, a row in `ops.pipeline_runs`.
- `dbt build` in CI.

**Out of scope**
- Consumption-based carbon intensity and cross-border flows (Future).
- Publication of gold or of any data outside the machine, and the licence questions that go with it (D-12).
- Dashboard, semantic layer, MCP server, scheduling, per-series freshness.
- Forecasting, prices for US zones, `interchange_hourly`.
- `dim_time` and local time (OQ-7). `ops.dq_results` (OQ-6).
- ADLS and any storage credential other than the Azurite connection string.

**Known limitations**
- Production-based intensity says nothing about imported electricity.
- US (carbon only) and EU (carbon and price) scores are not comparable.
- Emission factors are global lifecycle medians: they do not differ by country, plant or year, and open-cycle gas and lignite are not told apart from the one AR5 row used for them (D-16). The oil factor comes from an older report (SRREN) than the others.
- Some codes have no factor; the intensity covers the rest, and `factor_coverage_pct` says how much that is (D-13).
- Storage discharge is left out, so an hour met partly from storage shows the intensity of the other generation (D-14).
- EIA `WAT` is "hydro and pumped storage" where a balancing authority does not report `PS`. The EIA reference table (2026-12-22) lists CISO as not yet able to report the new sources.
- A source that publishes nothing for a zone during a whole UTC day is not detected (D-18).
- Weather for a past hour can still be the forecast value, if no run re-pulled that hour after it passed (spec 004).
- US fuel data lags by about a day, so recent US hours have demand and no intensity.

## 2. Decisions

"Basis" is the evidence behind each decision; `sources.md` is `docs/sources.md`. "004 D-n" is a decision of spec 004. "Decision" in the basis is the human's. D-9 and D-13 to D-23 were drafted by Claude Code and confirmed or amended by the human on 2026-12-23.

| # | Topic | Decision | Basis |
|---|---|---|---|
| D-1 | Emission factors | Lifecycle medians of IPCC AR5 WG3 Annex III, as a versioned dbt seed with source and page per row. Oil, which Annex III lacks: D-13. | Decision, 2026-12-23; `sources.md`, "Reference reading for spec 005" |
| D-2 | Code mapping | Every EIA `fueltype` and ENTSO-E `psr_type` maps to an energy source. An unmapped code fails the build. | Decision, 2026-12-23 |
| D-3 | Carbon intensity | Production-based per zone and hour: sum of generation × factor over total generation. No cross-border flows. Consumption (`A75` direction `consumption`, e.g. pumped storage) is not generation. Refined by D-13 to D-15. | Decision, 2026-12-23 |
| D-4 | Hourly values | ENTSO-E: power (MW) of an hour is the mean of its intervals (four at `PT15M`); price is the simple mean. The finest resolution that fully covers the hour is used. An incomplete hour has no value; it is counted, never imputed. | Decision, 2026-12-23; 003 D-9, D-20 |
| D-5 | Metrics | Per zone and hour: `carbon_intensity_g_per_kwh`, `renewable_share_pct`, demand, price (EU only), the weather variables, and `clean_cheap_window_score`: EU from normalised carbon and price per zone, US from carbon only. | Decision, 2026-12-23 |
| D-6 | Quality | dbt tests (`not_null`, `unique`, `relationships`, `accepted_values`, ranges) and contracts on gold models. | Decision, 2026-12-23 |
| D-7 | Publish | `gridcarbon publish gold` publishes only after a green `dbt build`, compares schemas, `MERGE`s into gold with delta-rs and records the run in `ops.pipeline_runs`. | Decision, 2026-12-23; ADR-0009 |
| D-8 | Dependencies | `dbt-core` and `dbt-duckdb`. No `pyarrow`. | Decision, 2026-12-23; spike 005 F-4. Versions: D-24 |
| D-9 | DE-LU price | The day-ahead (SDAC) price of DE-LU is `sequence` `1`; FR and ES have no sequence. Sequence 2 stays in silver only. An inference, not an ENTSO-E statement; revisit if gold prices look off. | Decision, 2026-12-23. Evidence: in the 2025-09-30 recorded response sequence 1 is `PT60M` and sequence 2 is not; SDAC went to 15 minutes for delivery day 2025-10-01 (SDAC notice); `entsoe-py` issue 521. `sources.md`, "Reference reading for spec 005" |
| D-10 | Delta reading | `delta_scan`, not dbt-duckdb's `delta` plugin. Our own dbt plugin calls `storage.configure_duckdb`. | Spike 005 F-1 to F-3 |
| D-11 | PR plan | PR1 spec and spike; PR2 dbt models, seeds, tests, CI `dbt build`; PR3 publish, end to end, real run, docs. | Decision, 2026-12-23 |
| D-12 | Gold stays local | Publication and licence (ENTSO-E 003 D-27, Open-Meteo CC BY) are decided with the dashboard. | Decision, 2026-12-23 |
| D-13 | Oil, and codes without a factor | `oil` is 840 gCO2eq/kWh, the 50th percentile of IPCC SRREN Annex II, Table A.II.4, p. 982, cited in the seed row. `coal_derived_gas`, `oil_shale`, `peat`, `waste`, `other`, `other_renewable` and `unknown` have no factor: they count in total generation and in the renewable share, and are left out of both the numerator and the denominator of the intensity. `factor_coverage_pct` is published next to it. No threshold (OQ-5). | Decision, 2026-12-23; AR5 Table A.III.2 has no row for them |
| D-14 | Storage | `BAT`, `PS`, `UES`, `OES`, `B10` and `B25` are storage: their discharge is not in total generation, and so in neither intensity nor renewable share. Their consumption is not generation either (D-3). | Decision, 2026-12-23. Discharge is not primary generation and its emissions are those of the charging mix |
| D-15 | Negative values | A negative EIA generation value (charging, pumping, station use) counts as 0 generation. | Decision, 2026-12-23 |
| D-16 | Factor choices | Lignite and hard coal use "Coal — PC" (820). Gas uses "Combined Cycle" (490). Biomass uses "dedicated" (230). `SUN` and `B16` use utility PV (48). `WND` uses onshore (11). `SNB` and `WNB` use solar and wind. Marine uses the pre-commercial "Ocean" row (17). | Decision, 2026-12-23; `design.md`, "Emission factors" |
| D-17 | Renewable | Biomass, geothermal, hydro, marine, solar, wind and other renewable. Waste, nuclear and storage are not. | Decision, 2026-12-23; a convention, not taken from a source |
| D-18 | Completeness | A series is one source code ("fuel") of a zone; for ENTSO-E both directions count together (a code can switch direction within an hour). The expected series of a zone-hour are those with any silver row in that UTC day, storage series (D-14) excluded: they do not feed the intensity, so a gap in them blanks nothing (amended 2026-12-23, OQ-4). An hour is complete when every expected series covers it: all intervals of one resolution (ENTSO-E), or one non-null value (EIA). Otherwise generation, intensity, renewable share and coverage are `null`, and the row stays. The `null` hours are counted per zone in `ops.pipeline_runs`. | Decision, 2026-12-23; `sources.md`, ENTSO-E recorder run OQ-2 (FR `B05`). Storage excluded from completeness: decision, 2026-12-23 |
| D-19 | Determinism | dbt runs with one thread and DuckDB `threads = 1`; published doubles are rounded to 6 decimals. | Decision, 2026-12-23; a difference in the last bits would rewrite rows on every run |
| D-20 | One command | `publish gold` runs `dbt build` itself, into a new temporary database, and publishes from it. It never publishes a database built earlier. | Decision, 2026-12-23; D-7 |
| D-21 | Score | Percentile rank per zone over the trailing 30 days (720 hours, the hour included): `1 - p` (US, carbon only) and `1 - (p_carbon + p_price) / 2` (EU). `null` with fewer than 24 values, or if an input of the zone's basis is `null`. **US and EU scores are not comparable.** | Decision, 2026-12-23; D-5 |
| D-22 | Window | `--start` / `--end` select the hours published; the build reads all of silver. Without them every hour is published. Publish deletes and rewrites gold within the published window: afterwards the window holds exactly the rows of the build, with no orphan rows. Rows that did not change are not rewritten (`design.md`, "Idempotency"; NFR-1). | Decision, 2026-12-23 |
| D-23 | Future hours | Weather is `null` for an hour that had not ended when the build started. A day-ahead price for a future hour is published. | Decision, 2026-12-23; 004 requirement "shall not present future hours as observed weather" |
| D-24 | dbt version | Stay on `dbt-core` 1.12 with `dbt-duckdb` 1.12 and accept the risk: `dbt-core` 1.12 requires `dbt-core-experimental-parser`, a source-only package whose build downloads a binary from outside PyPI (GitHub releases, SHA-256 checked). The wanted pin to 1.11 does not resolve: `dbt-core` 1.11 needs `pathspec<0.13` and `mypy>=2.4.1` needs `pathspec>=1.0`. `tzdata` and `pytz` arrive transitively; our code must not rely on them, and the `ZoneInfo` test stays. Revisit when a `dbt-core` without the download resolves, or `mypy` is allowed to go back to 1.x. | Decision, 2026-12-23; spike 005 F-9 |
| D-25 | Low factor coverage (OQ-5) | The intensity is kept whatever its coverage, and `factor_coverage_pct` is published next to it. No threshold-based `null` for now. | Decision, 2026-12-28; `sources.md`, "Gold real run (spec 005)" |

## 3. Functional requirements

- FR-1: The system shall seed one row per energy source with its factor (or none), the factor's source, table, row, statistic and page, and whether it is renewable or storage (D-1, D-13, D-14, D-17).
- FR-2: The system shall seed one row per (source system, code) for the 16 EIA codes and the 21 ENTSO-E codes of `design.md`; a code in silver with no row shall fail the build and be named (D-2).
- FR-3: Hourly values shall follow D-4 and D-18; the `null` hours shall be counted per zone.
- FR-4: Carbon intensity, renewable share and factor coverage shall follow D-3 and D-13 to D-17; with no generation to divide by, the value is `null`.
- FR-5: Demand shall come from `actual_load` (EU) and `region_hourly` type `D`, realised rows only (US), in MWh.
- FR-6: Price shall come from `day_ahead_price` with the sequence of D-9, in EUR/MWh, and be `null` for US zones.
- FR-7: Weather shall follow 004's time convention (radiation is the mean of the hour, the rest the value at its start) and D-23.
- FR-8: The score shall follow D-21, with a column naming its basis (`carbon` or `carbon_price`).
- FR-9: Gold models shall have enforced contracts and the tests of D-6.
- FR-10: `publish gold` shall run `dbt build` and write nothing to gold if it fails (D-7, D-20).
- FR-11: Before any gold write, every model's result shall be compared with its Delta schema (names, order, types) and its NOT NULL columns checked for nulls; one difference fails the run with nothing written.
- FR-12: Facts shall be written with `MERGE` on their natural keys, updating a row only when a value changed, with D-22; dimensions shall be overwritten only when their content changed (ADR-0009).
- FR-13: `publish gold` shall accept `--start` / `--end` as the other commands do: both or neither, UTC, exact hours, `[start, end)`.
- FR-14: Each run shall be recorded in `ops.pipeline_runs` with status, windows, per-model inserted, updated and deleted rows, `null` hours per zone (D-18) and an error summary.
- FR-15: A missing required silver table shall fail the run before `dbt build`, naming it.

## 4. Non-functional requirements

- NFR-1 (idempotency): Publishing twice from unchanged silver shall add no commit to any gold table, given that the same hours had ended (D-23). `ops.pipeline_runs` grows.
- NFR-2 (single writer): Only delta-rs writes Delta (ADR-0009).
- NFR-3 (secrets): No credential in any dbt file, log, target directory, database or error.
- NFR-4 (logs): Log lines shall be JSON with `run_id`, `source` (`gold`) and, when a window is given, `window_start` and `window_end`; dbt's own console output does not reach the log stream.
- NFR-5 (CI): CI shall build and test the models on a generated silver lake, with no source API call. DuckDB extensions are downloaded (spike 005 F-7).
- NFR-6 (telemetry): dbt usage statistics shall be off.

## 5. Acceptance criteria

- [x] AC-1 (FR-1): Given the factor seed, then every factor equals the value of `design.md` and every row with a factor names source, table and page (`oil`: SRREN Annex II, Table A.II.4, p. 982).
- [x] AC-2 (FR-2): Given silver with an unmapped `fueltype` or `psr_type`, when the build runs, then it fails naming the code and nothing is published.
- [x] AC-3 (FR-3, D-4): Given four quarters 100, 200, 300, 400 MW, then the hour is 250 MWh; given three of them, then `null`, counted.
- [x] AC-4 (FR-3, D-4): Given an hour fully covered at `PT15M` and at `PT60M`, then `PT15M` is used; given `PT15M` partial and `PT60M` present, then `PT60M`.
- [x] AC-5 (FR-3, D-18): Given a code that switches from consumption to generation within an hour, then the hour is complete and the consumption quarters count as 0 generation.
- [x] AC-6 (FR-3, D-18): Given a code present earlier that day and missing from an hour, then the hour's intensity and share are `null`, the row exists and the zone's count of `null` hours includes it.
- [x] AC-7 (FR-4): Given known generation of coal, wind, oil, waste, storage discharge and pumping, then intensity, share, total and `factor_coverage_pct` equal hand-computed values.
- [x] AC-8 (FR-4, D-15): Given a negative EIA value, then it counts as 0.
- [x] AC-9 (FR-5, FR-6): Given both DE-LU sequences, then the price is the mean of sequence 1; FR and ES prices are published; US prices are `null`; `DF` rows are not demand.
- [x] AC-10 (FR-7, D-23): Given weather for past and future hours, then past hours carry it and future hours do not.
- [x] AC-11 (FR-8, D-21): Given a known series of values, then scores equal hand-computed values; with 23 hours, `null`; an EU hour without price, `null`.
- [x] AC-12 (FR-9): Given each kind of bad data (duplicate key, out-of-range value, unknown zone), then a test fails the build.
- [x] AC-13 (FR-10): Given a failing dbt test, then no gold table changes and the run is recorded as `failed`.
- [x] AC-14 (FR-11): Given a gold table whose schema differs from a model, then no gold table changes.
- [x] AC-15 (FR-12, NFR-1): Given the same silver published twice, then gold is identical and no commit is added.
- [x] AC-16 (FR-12): Given a revised silver value, then only the affected rows change.
- [x] AC-17 (FR-13, D-22): Given a window, then rows outside it are untouched, and a row inside it that the build no longer has is deleted.
- [x] AC-18 (FR-14, FR-15): Given a successful run, a failed run and a missing silver table, then each has one `pipeline_runs` row that says so.
- [x] AC-19 (NFR-3, NFR-4, NFR-6): Given a publish on Azurite, then the key is in no log, file or database, and log lines are JSON.
- [x] AC-20 (NFR-5): Given a pull request, then CI runs `dbt build` on a generated silver lake.
- [x] AC-21 (D-11): Given one day of all three sources ingested into a scratch lake and published, then row counts, incomplete hours, coverage, a rerun and the answer to OQ-4 are recorded in `docs/sources.md` (manual check).

## 6. Open questions

Each open question names the task whose evidence or delivery answers it.

- **OQ-1:** Closed, 2026-12-23 -> D-13. Factors for codes without an AR5 row.
- **OQ-2:** Closed, 2026-12-23 -> D-9. The DE-LU sequence (not checked in the Transparency web interface).
- **OQ-3:** Closed, 2026-12-23 -> D-21. The score normalisation.
- **OQ-4 (T10, real run):** How often is an hour `null`? (Whether storage series count is closed, 2026-12-23: they are excluded, D-18.)
- **OQ-5:** Closed, 2026-12-28 -> D-25. An intensity with low `factor_coverage_pct` is not made `null`.
- **OQ-6:** Closed, 2026-12-23. No `ops.dq_results` in this spec (deferred here by specs 002 to 004): the counts in `pipeline_runs` and the `dbt build` results are enough. Revisit with orchestration.
- **OQ-7 (T11):** `dim_time` with local time is not requested here; T11 records it for the dashboard spec.

**Blocks PR2:** nothing.
