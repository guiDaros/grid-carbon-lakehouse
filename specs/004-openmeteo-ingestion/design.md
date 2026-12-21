# 004 — Open-Meteo weather ingestion: Design

## Overview

`gridcarbon ingest openmeteo` plans a window and requests each of the five zones. For each (zone, chunk) it makes one request, checks the response, then writes bronze, quarantine, silver and the coverage watermark, in that order (D-4). All Delta writes go through delta-rs (ADR-0009) and all paths through `storage.table_uri`. `D-n`, `FR-n`, `AC-n` and `OQ-n` refer to `requirements.md` of this spec.

Terms: a **window** is `[start, end)` in UTC hours. The only **dataset** is `weather_hourly`. A **source time** is one entry of `hourly.time`. A **row** is one hour of one zone, built from two consecutive source times (D-9). The run's **end** is the effective window's end.

What is known about Open-Meteo, from the four pages read on 2026-12-21 (`/en/docs`, `/en/docs/historical-forecast-api`, `/en/terms`, `/en/licence`). No API request was made.

| Item | State |
|---|---|
| Hosts and path | **Documented:** `/v1/forecast` on `api.open-meteo.com` (the host name itself is not on the pages' text: **not verified**) and `historical-forecast-api.open-meteo.com` ("API is identical", only the host differs) |
| Parameters `latitude`, `longitude`, `hourly`, `wind_speed_unit=ms`, `timezone` (default GMT), `past_days` 0–92, `forecast_days` 0–16, `past_hours`, `forecast_hours`, `start_date`/`end_date`, `start_hour`/`end_hour` | **Documented.** Inclusiveness of `end_hour` / `end_date` **not stated** |
| Variables and valid time | **Documented:** temperature, wind and cloud cover are instant; `shortwave_radiation` is the preceding hour's mean |
| `wind_speed_100m` | Listed on the historical page; **not** in the Forecast API's list (OQ-1) |
| Response shape | **Documented:** `utc_offset_seconds`, `timezone`, `hourly.time` plus one array per variable, `hourly_units`; grid-cell `latitude`/`longitude` differ from the request |
| Errors | **Documented:** HTTP 400 with `{"error": true, "reason": ...}` |
| Stitching | **Documented:** each model run is stitched to the previous one; historical coverage from about 2021/2022; model versions change over time |
| Past hours changing between runs; nulls; unit strings; earliest date per point; `Retry-After` | **Not verified** (OQ-2, OQ-4 to OQ-6) |
| Limits, licence | **Documented** (D-13) |

## Components & files

### Refactor (first task, D-15)

**Move-only**, apart from the parameters needed to share the code. EIA and ENTSO-E behaviour, schemas, table paths, log events, logger names and error texts do not change.

| Neutral module | Moves into it | From | What stays per source |
|---|---|---|---|
| `src/gridcarbon/coverage.py` | `regular_window(end, coverage, pairs, reprocessing, max_gap)`, `backfill_window(requested, current_hour, reprocessing)`, `coverage_chunk(window, end)` | `_regular_window` / `_backfill_window` of both planners (same code and messages); `entsoe/planner.py` | `plan`, `Plan`, chunking, streams or pairs |
| `src/gridcarbon/bronze.py` | `BRONZE_SCHEMA`, `BRONZE_PARTITION_BY`, `HTTP_OK` | both `writers.py` | Row builders, URIs |
| `src/gridcarbon/run.py` | The run skeleton: planning with a failed record, `running` / `succeeded` / `failed` writes, run context and requested-window context, failure recording, `error_fields(error, safe_types)`; `NoDataError` and the empty-pair helpers | both `ingest.py` | Chunk loop and write order, client, position fields and `RunError.detail`, safe error types, the backfill warning text |
| `src/gridcarbon/sources/transport.py` | `key: SecretStr \| None` and `key_param: str \| None`, both or neither; `echo_error` optional with them. Without a key: no echo check, no key parameter | — | — |

**Seams kept for the existing tests.** `read_coverage`, `record_run` and the source's logger are passed to the skeleton by each `ingest.py`, looked up there at call time, so patches of `ingest.record_run` still apply. `ingest.EiaClient`, `ingest.EntsoeClient`, `ingest.parse_chunk`, `ingest.merge_silver`, `ingest.advance_watermarks` and the other patched names stay where they are; `run_ingest` and `error_fields` keep their names and signatures.

**Proof (FR-16, AC-23).** The diff of `tests/` is reviewed: import lines only (expected: `BRONZE_SCHEMA` in the three EIA and ENTSO-E writer test files, `coverage_chunk` in `test_entsoe_planner.py`). New tests for the optional key are additions. Exceptions: **none**; any other edit is a stop and is listed here before it is made. Unit and integration suites, `ruff` and `mypy --strict` pass.

**Done (T1a to T1d, 2026-12-21).** Test edits: the import lines above and the new file `tests/unit/test_transport_keyless.py` (8 cases, AC-21). `entsoe/ingest.py` re-exports `NoDataError` so its tests did not change. Moved definitions were compared by AST with HEAD, and the requests, Delta writes and log lines of the 112 EIA and ENTSO-E ingest, CLI and end-to-end tests were identical before and after, wall-clock values and temporary names masked.

### Open-Meteo

| Path | Responsibility |
|---|---|
| `src/gridcarbon/sources/openmeteo/config.py` | Typed `Final` constants: points, variables, expected units, ranges, hosts |
| `.../planner.py` | Pure: window from coverage, one chunk per zone (regular) or 7-day chunks (backfill) |
| `.../requests.py` | Pure: host and parameters per (mode, zone, chunk). Shared with the recorder |
| `.../client.py` | `OpenMeteoClient`: one request through `SourceClient` without a key; `OpenMeteoError` |
| `.../models.py` | Pydantic v2: response envelope and `HourValues` (finite, in range) |
| `.../parser.py` | Pure: strict UTF-8, envelope checks, hour building (D-9, D-10), duplicates, quarantine |
| `.../writers.py` | Bronze append, silver schema and `MERGE`, table URIs |
| `.../ingest.py` | One run over `run.py`: chunk loop, write order, counts, end-of-run check |
| `src/gridcarbon/cli.py` | `ingest openmeteo [--start] [--end]` |
| `tests/tools/record_openmeteo_fixtures.py`, `tests/fixtures/openmeteo/` | Recorder and fixtures, committed as received (D-14) |
| `.gitattributes`, `.pre-commit-config.yaml` | Extend the fixture rules (`-text`, no whitespace fixers) to `tests/fixtures/openmeteo/` |

No new dependency.

**Constants**

| Constant | Value | Source |
|---|---|---|
| Points | the five of D-1 | D-1 |
| Variables and expected units | `temperature_2m` °C, `wind_speed_10m` m/s, `wind_speed_100m` m/s, `shortwave_radiation` W/m², `cloud_cover` % (strings confirmed by the recorder, OQ-6) | D-2 |
| Valid ranges (proposed) | temperature −90 to 60; wind 0 to 150; radiation 0 to 1500; cloud 0 to 100 | Sanity limits |
| Minimum interval between request starts | 1 s | D-13 |
| Reprocessing window; maximum gap | 72 h; 7 days | D-6 |
| Forecast horizon | 48 h | D-3 |
| Backfill chunk | 7 days | FR-5 |
| Maximum quarantine share | 5% (shared) | D-5 |
| Attempts; backoff; `Retry-After` cap; timeout | 5; 1 to 60 s; 60 s; 30 s (shared) | NFR-2, NFR-6 |

**Requests.** Common parameters: `latitude`, `longitude`, `hourly=temperature_2m,wind_speed_10m,wind_speed_100m,shortwave_radiation,cloud_cover` (`wind_speed_120m` in place of `wind_speed_100m` on both hosts if D-17 applies; the silver columns follow), `wind_speed_unit=ms`, `timezone=GMT`. `models`, `cell_selection` and `elevation` are not sent.

Both modes send `start_hour` and `end_hour` (`YYYY-MM-DDTHH:00`), never `past_days` or `forecast_days` (D-3).

| Mode | Host | `start_hour` | `end_hour` (if inclusive) |
|---|---|---|---|
| Regular | Forecast | `start` | `end + 48h`. One request per zone |
| Backfill | Historical Forecast | chunk start | chunk end |

In both, the last source time is the extra one D-9 needs for the radiation of the last row. Inclusiveness is assumed until the recorder shows it (OQ-3); if `end_hour` is exclusive, the planner sends one hour later. The parser keeps only rows that start in the request window.

**Planner** (pure; `now` and coverage passed in)
- Regular: `end = floor_hour(now)`; `regular_window` over the five zones; request window `[start, end + 48h)`, one chunk. The gap rule bounds it at 9 days.
- Backfill: `backfill_window`; `split` into 7-day chunks.
- Coverage: `coverage_chunk(chunk, end)`, so `covered_through` is never later than `end - 1h`.

**Parsing** (in this order; steps 1–3 fail the chunk)
1. Strict UTF-8 (before bronze), then JSON with an object root and no `error`.
2. `utc_offset_seconds == 0`; `hourly.time` and the five variables present with equal lengths; `hourly_units` as expected.
3. Times in `YYYY-MM-DDTHH:MM`, on the hour, strictly consecutive, spanning the request window: first ≤ window start, last ≥ window end.
4. For each pair of consecutive source times `(T, T + 1h)` with `T` in the window: instant values from `T`, radiation from `T + 1h`. `rows_read` counts these pairs.
5. Any `null` among the five: skipped and counted (`rows_skipped` of the chunk). A non-number (strings and booleans included), non-finite or out-of-range value: the hour is quarantined. Otherwise a `SilverRow`.

The guard label is `weather_hourly/<zone>`.

## Data contracts

`ts` is Arrow `timestamp[us, tz=UTC]`; `NN` = not null. Source `openmeteo`.

### `bronze/openmeteo/weather_hourly_pages` — one row per response, append-only
The shared bronze schema. `route` = `weather_hourly`; `params` sorted JSON pairs as sent (they identify the zone by its coordinates); `page_offset` 0; `http_status` 200; `payload` the body as strict UTF-8. The host is not a column: `requested_start` is null exactly in a regular run (Forecast host) and set in a backfill (Historical Forecast host).

### `silver/openmeteo/weather_hourly` — unpartitioned

| Column | Type | Null |
|---|---|---|
| `zone` (key) | string | NN |
| `period_start_utc` (key) | ts | NN |
| `temperature_2m`, `wind_speed_10m`, `wind_speed_100m`, `shortwave_radiation`, `cloud_cover` | float64 | NN |
| `temperature_2m_unit`, `wind_speed_10m_unit`, `wind_speed_100m_unit`, `shortwave_radiation_unit`, `cloud_cover_unit` | string | NN |
| `value_hash`, `first_seen_at`, `last_updated_at`, `revision_count`, `last_run_id` | as spec 002 | NN |

`value_hash` covers the five values and five units; a revision rewrites them together.

### `quarantine/openmeteo/weather_hourly`
The shared schema. `record` is canonical JSON of the zone, both source times and the five raw values; `reason` `invalid_record` or `conflicting_duplicate`; `page_offset` 0. (Consecutive times are enforced, so duplicates cannot reach this step; the reason stays for the shared contract.)

### `ops`
`watermarks`: (`openmeteo`, `weather_hourly`, zone). `pipeline_runs`: `command` `ingest openmeteo`; one `route_counts` entry, `weather_hourly`, summed over zones: chunks, pages, rows fetched (hours read), inserted, updated, quarantined, and `empty_zones` when present. Skipped `null` hours are also stored, per (zone, chunk), as `skipped_hours`: `{"<zone>": {"<chunk start>": n}}`, present only when some hour was skipped. `ops.StreamCounts` gains this optional field and, like `empty_zones`, leaves it out of the JSON when empty, so EIA and ENTSO-E rows are unchanged. No table schema change. It is also a field of the chunk's log line.

## Flow

```text
CLI: run_id, settings
 └─ read coverage → plan ──fail──> pipeline_runs: failed; exit 1 (no request made)
     └─ pipeline_runs: running
         └─ for each zone (CISO, ERCO, DE-LU, FR, ES), for each chunk (oldest first):
             1. fetch                  (throttle, retry, status)
             2. decode as strict UTF-8 (failure: nothing written)
             3. append bronze
             4. parse                  (envelope, times; hours, quarantine)
             5. MERGE quarantine       (skipped if empty)
             6. quarantine-rate guard
             7. MERGE silver           (skipped if empty)
             8. advance watermark      (only if the chunk has data; clipped to run end)
         └─ regular run: zones without data? ──yes──> failed, naming each
            backfill:     warn, record empty_zones
         └─ pipeline_runs: succeeded | failed
```

**What a failure leaves behind**

| Failure point | Left behind | Recovery |
|---|---|---|
| Settings, arguments | Nothing (log line only) | Fix and rerun |
| Planning (no watermark, gap, future `--end`) | `pipeline_runs` failed | Backfill |
| Fetch: retries exhausted, other status (400, ...) | Nothing from this chunk; earlier chunks stay | Rerun; for 400, fix the request |
| Body not UTF-8 | Same | Investigate |
| After bronze: JSON, `error`, offset, variables, units, lengths, times | Bronze row; nothing else | Investigate the payload; fix; rerun |
| Quarantine-rate guard | Bronze and quarantine | Fix; the next run refetches |
| Silver or watermark write | Earlier steps | Rerun; `MERGE` makes it safe |
| No data for a zone (end of run) | Everything else committed | Check the request; after 7 days, backfill or the runbook |
| Final `pipeline_runs` write, or process killed | Row stays `running` | Known limitation (002) |

## Idempotency & reprocessing

- Silver: `MERGE` on the key, update only on a changed hash. Identical responses add no commit (NFR-7).
- Real reruns are **not** expected to be no-ops: forecasts change between model runs.
- Bronze appends on every run. Quarantine is insert-only. Watermarks only move forward.
- A `null` never overwrites a stored value (D-10).
- Rebuild from bronze stays possible: the parser takes payload bytes. No command now.

## Trade-offs

| Option | Pros | Cons | Decision |
|---|---|---|---|
| Shift radiation to the hour it covers vs store at source time | One meaning of `period_start_utc` across sources | A row combines two source times | Shift (D-9) |
| Skip incomplete hours vs nullable columns | No `null` overwrites; a missing variable fails loudly | One missing variable hides the other four | Skip (D-10) |
| Wide table vs one row per variable | Simple joins | A new variable changes the schema | Wide (D-11) |
| `start_hour`/`end_hour` vs `past_days` | Exact range, independent of the server's date | Inclusiveness to be verified | `start_hour`/`end_hour` (D-3) |
| `best_match` vs a pinned model | Best local resolution, every variable filled | Model mix changes unannounced | `best_match` (OQ-7) |
| Shared run skeleton vs a third copy | One failure-recording path | EIA and ENTSO-E code changes | Shared (D-15) |

## Testing strategy

Unit tests use `respx`, recorded fixtures, injected clock and sleep and local Delta tables. Hand-written JSON proves our code only and copies shapes seen in the fixtures. Integration tests run against Azurite. CI calls no Open-Meteo endpoint.

| AC | Type | What proves it |
|---|---|---|
| AC-1, AC-8 | Unit on fixtures | Hosts and parameters per zone; byte round trip |
| AC-2 to AC-6 | Unit | Planner, CLI and request cases |
| AC-7 | Unit | Failure on the second zone |
| AC-9 to AC-12 | Unit | Pure parser cases |
| AC-13 | Unit | 5% boundary |
| AC-14, AC-15 | Unit + integration | Same window twice; revision metadata |
| AC-16, AC-17 | Unit + integration | Watermark rows, future hours, older and concurrent writes |
| AC-18 to AC-20, AC-26 | Unit | End-of-run check, `empty_zones`, `pipeline_runs` |
| AC-21, AC-22 | Unit | Keyless transport; quoting errors |
| AC-23 | Unit + integration | Spec 002 and 003 suites; reviewed test diff |
| AC-24, AC-25 | Manual | Recorded in `docs/sources.md` |

Also: a full run twice over `az://`.

**Recorder (D-14).** Run by Claude Code; writes each body as received with a `.meta.json` (status, params, host, time). Small windows:
1. each zone on both hosts, a recent day (OQ-1, OQ-6);
2. the same past window on both hosts, and the Forecast request repeated after a model update (OQ-4);
3. `start_hour` / `end_hour` on both hosts, inclusiveness (OQ-3); if the Forecast API does not serve `wind_speed_100m`, apply D-17 and record again with `wind_speed_120m`;
4. probes for the earliest date, a future date on the historical host, the latest past hour (OQ-2, OQ-5);
5. one unknown variable (HTTP 400).

**Real run (AC-25).** Run by Claude Code against a throwaway local lake: backfill of one day, regular run, rerun, and a second rerun after a model update (OQ-4). Counts go to `docs/sources.md`.

## Open questions

See `requirements.md` section 6.

## Related ADRs

0001, 0005, 0009, 0010, 0011, 0012. No new ADR is proposed and no decision here contradicts one. ADR-0005 speaks of EIA and ENTSO-E only; whether to add weather (two endpoints, forecasts that become the past value) is the human's call in PR3.
