# 004 — Open-Meteo weather ingestion: Requirements

## 1. Goal and scope

Ingest hourly weather for the five zones of specs 002 and 003 into bronze and silver, so that later specs can explain when and where electricity is cleanest and cheapest. Re-running any window with the same responses must give the same result.

**In scope**
- Zones CISO, ERCO, DE-LU, FR and ES, one representative point each.
- Hourly `temperature_2m`, `wind_speed_10m`, `wind_speed_100m`, `shortwave_radiation` and `cloud_cover`.
- Bronze (raw JSON), silver (typed, merged), quarantine and watermarks.
- Backfill of any window with `--start` / `--end`.
- `ops.pipeline_runs`, as in spec 002.
- A refactor of the code that specs 002 and 003 duplicate into neutral modules, without behaviour change (D-15).

**Out of scope**
- Weighted multi-point averaging per zone (Future).
- Other variables, other zones, 15-minute weather, station observations, ERA5 (Historical Weather API).
- Pinning weather models (OQ-7).
- Gold models and scheduling. `ops.dq_results` (gold spec).
- A command that rebuilds silver from bronze (Future); the parser still works from bronze payload bytes.
- A change to `check-credentials`: Open-Meteo has no key.

**Known limitations**
- Every value is weather **model** output, not a measurement. A past hour is a short-range forecast stitched from successive model runs (`sources.md`, Open-Meteo).
- One point does not represent a whole zone: it says little about weather, load sensitivity, wind or solar resources far from it. Weighted multi-point averaging is Future (`README.md`).
- The default model selection (`best_match`) can change its model mix over time and between the two endpoints, so a long series is not homogeneous (OQ-4, OQ-7).
- Silver does not say whether a value was still a forecast when last written, or how far ahead. `revision_count` counts forecast updates as revisions.
- A backfill over hours a regular run already wrote overwrites them with the other endpoint's values (last write wins, ADR-0005).
- A chunk with no data never advances a watermark, so a real upstream outage that covers a whole 7-day chunk cannot be crossed (as spec 003 D-24; `docs/runbook.md`).
- Missing hours at the end of a window with data are marked as covered (as spec 003 D-17).
- A wrong coordinate is not detected: any point on Earth returns plausible weather.

**Requirement on the gold spec**
- Gold shall treat `shortwave_radiation` as the mean over `[period_start_utc, period_start_utc + 1h)` and the other four variables as the value at `period_start_utc` (D-9).
- Gold shall not present future hours as observed weather.
- Anything that displays Open-Meteo data shall carry the attribution link (D-13).

## 2. Decisions

"Basis" is the evidence behind each decision; `sources.md` is `docs/sources.md`. "002 D-n" and "003 D-n" are decisions of specs 002 and 003. "Proposed" marks a decision drafted by Claude Code that the human has not yet confirmed.

| # | Topic | Decision | Basis |
|---|---|---|---|
| D-1 | Zones and points | CISO, ERCO, DE-LU, FR and ES, one point each (table below). The coordinates are a design choice, not a measured centroid. | Decision, 2026-12-21; coordinates approved as a design choice, 2026-12-21 |
| D-2 | Variables | Hourly `temperature_2m` (°C), `wind_speed_10m` and `wind_speed_100m` (m/s; fallback height: D-17), `shortwave_radiation` (W/m²), `cloud_cover` (%). The request sends `wind_speed_unit=ms` and `timezone=GMT`. | Decision, 2026-12-21; `sources.md`, Open-Meteo (`wind_speed_100m` on the Forecast API not documented, OQ-1) |
| D-3 | Endpoints and range | A regular run uses the Forecast API, up to `end` plus 48 hours. A backfill uses the Historical Forecast API, which has the same parameters and response format. Both send the range as `start_hour` / `end_hour`, not `past_days` / `forecast_days`. The recorder verifies whether `end_hour` is inclusive and the planner follows the evidence. | Decision, 2026-12-21 (amended the same day, was `past_days` for regular runs); [docs](https://open-meteo.com/en/docs), [historical forecast](https://open-meteo.com/en/docs/historical-forecast-api) |
| D-4 | Architecture | As specs 002 and 003. Per chunk: bronze (raw JSON as received) -> quarantine -> quarantine-rate guard -> silver `MERGE` -> coverage watermark. A regular run and a backfill. | Decision, 2026-12-21; 002 D-31, D-51 |
| D-5 | Quarantine-rate guard | If more than 5% of the records read in a chunk are quarantined, the chunk fails before the silver `MERGE` and the watermark advance. | Decision, 2026-12-21; 002 D-51 |
| D-6 | Reprocessing, gap, future end | A regular run re-pulls at least the last 72 hours. A gap of more than 7 days fails and asks for a backfill. A backfill pads its start by 72 hours and rejects a future `--end`. | Decision, 2026-12-21; 002 D-17, D-29, D-39 |
| D-7 | Coverage | `source='openmeteo'`, `route`=dataset (`weather_hourly`), `respondent`=zone. Never beyond the run's `end` minus 1 hour. Future hours are stored and never count. | Decision, 2026-12-21; dataset name confirmed: D-21; 003 D-11, D-16 |
| D-8 | No data | A chunk with no data never advances the watermark. In a regular run, a zone with no data over its whole window fails the run at the end, after every other zone ran. A backfill warns and records the zone under `empty_zones`. | Decision, 2026-12-21; 003 D-17, D-23, D-35 |
| D-9 | Time convention | `period_start_utc` is the start of the hour a row describes. The four instant variables of the source time `T` go to the row `T`. `shortwave_radiation` of source time `T` is a mean over the **preceding** hour, so it goes to the row `T - 1h`. A row is built only when the response holds both `T` and `T + 1h`. | Decision, 2026-12-21; [docs](https://open-meteo.com/en/docs), "Hourly Parameter Definition" ("Valid time"); consistent with 002 D-28 |
| D-10 | Records and nulls | A record is one hour of one zone's response. An hour in which any of the five values is `null` is **skipped**: not stored, not quarantined, not counted as data. Skipped hours are counted per (zone, chunk) in `ops.pipeline_runs.route_counts`. A (zone, chunk) in which every hour is skipped has no data: its watermark does not advance, and it counts for the end-of-run no-data check of a regular run (D-8). A value that is present but invalid (not a finite number, or outside its range) quarantines the hour. | Decision, 2026-12-21. Keeps silver columns NOT NULL and stops a `null` from overwriting a stored value |
| D-11 | Silver | One table, `weather_hourly`, key (`zone`, `period_start_utc`), one column per variable plus one unit column per variable. `MERGE` on a value hash, with revision metadata. Revisions of future hours are expected on every run. | Decision, 2026-12-21; per-variable unit columns confirmed: D-21 |
| D-12 | No API key | No key is configured or sent. The transport's key parameter becomes optional; without a key there is no echo check. Logs still carry only safe fields, and request URLs are never logged. | Decision, 2026-12-21; [docs](https://open-meteo.com/en/docs), `apikey` (commercial only) |
| D-13 | Limits and licence | Throttle 1 request per second. Official free limits: fewer than 600 calls per minute, 5,000 per hour and 10,000 per day (the same page's table also lists 300,000 per month); non-commercial use only. Data is CC BY 4.0: credit, a link to the licence, changes indicated, and a link next to any displayed data. | Decision, 2026-12-21; [terms](https://open-meteo.com/en/terms), [licence](https://open-meteo.com/en/licence) |
| D-14 | Fixtures and runs | Recorded responses are committed as received, with attribution in `docs/sources.md` and `README.md`; there is no sanitizer. No secret is involved, so Claude Code runs both the recorder and the real run, with network access for those steps only. | Decision, 2026-12-21; CC BY 4.0 |
| D-15 | First task | A refactor without behaviour change moves into neutral modules the run loop skeleton, the regular and backfill window rules and the bronze schema, and makes the key of `SourceClient` optional. EIA and ENTSO-E tests change import lines only, plus any exception listed in `design.md`. | Decision, 2026-12-21; the deferral in 003 `design.md` |
| D-16 | Concurrency | One run per process; concurrent runs are not supported. | As 002 D-7 |
| D-17 | Fallback wind height | If the recorder shows that the Forecast API does not serve `wind_speed_100m` (an error, or only `null`), **both** endpoints request `wind_speed_120m` instead, and the silver columns are `wind_speed_120m` and `wind_speed_120m_unit`. Consistency between regular and backfill values matters more than the exact height. The recorder applies the rule. | Decision, 2026-12-21 (OQ-1) |
| D-18 | Non-commercial use | A portfolio project with no ads, subscriptions or customers is non-commercial use of the free API. Revisit if it is used in a job or a product. Attribution under CC BY 4.0 goes in `README.md` and later in any dashboard. | Decision, 2026-12-21 (OQ-9); [terms](https://open-meteo.com/en/terms) |
| D-19 | `end_hour` | `end_hour` is inclusive on both hosts: the planner sends the last source time itself. | Recorder, 2026-12-21 (OQ-3); `sources.md`, Open-Meteo recorder run |
| D-20 | Wind height | The Forecast API serves `wind_speed_100m`, so D-17 does not apply and both hosts are asked for 100 m. | Recorder, 2026-12-21 (OQ-1) |
| D-21 | Names and units | The dataset is `weather_hourly` (D-7). Silver keeps one unit column per variable (D-11); the expected strings are `°C`, `m/s`, `m/s`, `W/m²`, `%`, and any other fails the chunk (FR-9). | Decision, 2026-12-21; recorder (OQ-6) |
| D-22 | Missing data and errors | No data inside the allowed range comes as HTTP 200 with `null`s, handled by D-10. A wrong request comes as HTTP 400 `{"error": true, "reason": ...}`, a chunk failure without retry (NFR-2) whose `reason` is never logged (NFR-3). | Recorder, 2026-12-21 (OQ-5) |
| D-23 | Earliest date | A backfill `--start` before 2022-01-01T00:00Z is rejected before any request with a clear error (amended 2026-12-21; was: no earliest date enforced): the recorder saw all five variables for every zone from that date. The check is on `--start`, not on the 72-hour padding before it, whose hours may be skipped (D-10). The host accepts dates from 2016-01-01; all five variables were seen on 2021-01-01 for DE-LU, FR and ES and on 2022-01-01 for CISO and ERCO (no `wind_speed_100m` on 2021-01-01). The exact first day is not known. | Recorder, 2026-12-21 (OQ-2); decision, 2026-12-21 |
| D-24 | Host agreement | The two hosts returned identical values for overlapping hours, so a backfill over regular-run hours is expected to change little. Whether past hours change between model runs is left to the real run (OQ-4). | Recorder, 2026-12-21 (OQ-4) |
| D-25 | Validation ranges | Inclusive: temperature −90 to 60; both wind speeds 0 to 150; radiation 0 to 1500; cloud cover 0 to 100. | Decision, 2026-12-21; sanity limits, all recorded values inside |
| D-26 | Model | Keep `best_match`; no model is pinned. Revisit if values jump. | Decision, 2026-12-21 (OQ-7) |
| D-27 | Call weighting | Not material: 5 requests per regular run, about 120 a day, far below 10,000 a day. A request with many variables or a long range may count as more than one call. | Decision, 2026-12-21 (OQ-8) |
| D-28 | Past hours change | Past hours on the Forecast API can change between model runs; the 72-hour re-pull and the hash-conditional `MERGE` pick such changes up. | Real run, 2026-12-21 (OQ-4); `sources.md` |
| D-29 | Backfill without data | A zone with no data over a backfill's whole window logs a warning and is recorded under `empty_zones` in `ops.pipeline_runs` (as 003 D-35), with the shared helpers of `run.py`. The run succeeds. | Decision, 2026-12-21; D-8 |

**Points (D-1).** The rationales are general geographic reasoning, **not verified against load or capacity data**.

| Zone | Latitude, longitude | Near | Rationale |
|---|---|---|---|
| CISO | 35.37, -119.02 | Bakersfield | Generation-weighted: between Central Valley and Mojave solar and Tehachapi wind |
| ERCO | 31.55, -97.15 | Waco | Load-weighted: between Dallas-Fort Worth, Austin and Houston |
| DE-LU | 51.31, 9.49 | Kassel | Central compromise between northern wind, southern solar and western load |
| FR | 47.90, 1.90 | Orléans | Close to the Paris load area and the Beauce wind farms, outside the urban heat island |
| ES | 39.86, -4.03 | Toledo | Between the Madrid load area and Castilla-La Mancha wind and solar |

## 3. Functional requirements

- FR-1: The system shall ingest the variables in D-2 for the points in D-1, through `gridcarbon ingest openmeteo`.
- FR-2: The command shall accept `--start` / `--end` in UTC as `[start, end)`. Without both it is a regular run; giving only one of the two is an error. A window not aligned to the hour is an error. An `--end` later than now floored to the hour (UTC) is an error before any request.
- FR-3: A backfill's effective window shall be [start minus 72 hours, end). Requested and effective windows shall both be logged.
- FR-4: A regular run shall set `end` to now floored to the hour (UTC) and `start` to the earlier of (the minimum, over the five zones, of `covered_through` plus 1 hour) and (`end` minus 72 hours). A zone with no watermark fails the run and asks for a backfill. A gap of more than 7 days fails; exactly 7 days passes.
- FR-5: A regular run shall make one request per zone to the Forecast API, covering [start, end + 48 h). A backfill shall split the effective window into chunks of at most 7 days and make one request per (zone, chunk) to the Historical Forecast API, never past `end` except for the one source time FR-8 needs. Both state the range with `start_hour` / `end_hour` (D-3).
- FR-6: The unit of work is (zone, chunk). Nothing is written until the response is fetched and checked for HTTP status 200 and valid UTF-8; then bronze is written, before parsing. The first technical failure fails the run and stops it; chunks already committed stay.
- FR-7: Bronze shall store each HTTP 200 body that passes the FR-6 checks exactly as received, append-only, with the ingestion metadata listed in ADR-0005, including bodies that later fail the chunk.
- FR-8: Silver shall hold, per D-9, `zone`, timezone-aware UTC `period_start_utc`, the five values as numbers and their units. Only rows whose start lies in the request window (FR-5) are kept.
- FR-9: A response shall fail its chunk when it is not a JSON object with the expected shape, holds `error`, has a `utc_offset_seconds` other than 0, lacks a requested variable or its unit, has a unit other than the expected one, has arrays of different lengths, has times that are not consecutive hours, or does not span the request window. Bronze is kept; nothing reaches quarantine, silver or the watermark.
- FR-10: Records that fail validation, and conflicting duplicates, shall go to quarantine without stopping the run, subject to FR-11. Hours with a `null` are skipped and counted per (zone, chunk) in `route_counts` (D-10).
- FR-11: If more than 5% of the records read in a chunk are quarantined, the chunk shall fail after bronze and quarantine are written and before the silver `MERGE` and the watermark advance, and the run fails. Skipped hours count as read.
- FR-12: Silver shall be written with `MERGE` on (`zone`, `period_start_utc`). An existing row shall be updated only when its value hash changed. Rows keep `first_seen_at`, `last_updated_at` and `revision_count`, none of which takes part in change detection.
- FR-13: One watermark shall be kept per D-7. It means "contiguously covered up to", advances only after the silver `MERGE` of a chunk with data succeeds, never moves beyond the run's `end` minus 1 hour and never moves backwards. A disjoint backfill writes the data, leaves the watermark unchanged and logs a warning with both values.
- FR-14: A chunk "has data" when at least one row to be merged starts in `[chunk.start, min(chunk.end, end))`. A chunk without data shall not advance the watermark. In a regular run each zone without data shall be named in one error at the end of the run, which then fails; a backfill follows D-8.
- FR-15: Each run shall be recorded in `ops.pipeline_runs`, with its status, windows, per-dataset counts, skipped hours per (zone, chunk) and an error summary.
- FR-16: The refactor of D-15 shall not change the behaviour of `gridcarbon ingest eia`, `gridcarbon ingest entsoe` or `gridcarbon check-credentials`, nor any existing table schema.

## 4. Non-functional requirements

- NFR-1 (throttling): Request starts, retries included, at most 1 per second, per process.
- NFR-2 (retry): HTTP 429, 500, 502, 503, 504, timeouts and connection errors shall be retried with jittered exponential backoff between 1 and 60 seconds, 5 attempts in total; `Retry-After` is honoured, capped at 60 seconds. No other status is retried. Redirects are not followed.
- NFR-3 (safe logs and errors): Log lines and exception messages shall hold no request URL and no response text, the API's `reason` included.
- NFR-4 (logs): Log lines shall be JSON and carry `run_id`, `source`, `window_start` and `window_end`.
- NFR-5 (tests): CI shall never call the real Open-Meteo API.
- NFR-6 (timeout): 30 seconds, as the shared transport.
- NFR-7 (idempotency): Rerunning a window with unchanged responses shall add no commit to silver, quarantine or watermarks. Bronze and `ops.pipeline_runs` do grow.

## 5. Acceptance criteria

- [x] AC-1 (FR-1, FR-5): Given recorded responses for the five zones, when a backfill is ingested, then each zone is requested at its coordinates from the Historical Forecast host with the variables, units and timezone of D-2, and its rows reach `weather_hourly`.
- [x] AC-2 (FR-2): Given only `--start`, an unaligned bound, or an `--end` one hour after the current hour, when the command runs, then it fails before any request; an `--end` equal to the current hour is accepted.
- [x] AC-3 (FR-3): Given a backfill of [00:00, 03:00), when it is planned, then the effective window starts 72 hours earlier and both windows are logged.
- [x] AC-4 (FR-4): Given `covered_through` per zone, when a regular run is planned, then `start` follows FR-4; one missing zone fails it and names it.
- [x] AC-5 (FR-4): Given a gap of more than 7 days, when a regular run is planned, then it fails before any request; exactly 7 days is accepted.
- [x] AC-6 (FR-5, D-3): Given a regular run, then there are exactly five requests, to the Forecast host, whose `start_hour` and `end_hour` give the source times from `start` to `end + 48h` inclusive, and no `past_days` or `forecast_days`.
- [x] AC-7 (FR-6): Given a failed request for the second zone, then the first zone's data stays, nothing of the second is written and no later zone is requested.
- [x] AC-8 (FR-7): Given a recorded response, when it is ingested, then the bronze payload encoded as UTF-8 equals the response bytes.
- [x] AC-9 (FR-8, D-9): Given known values at times `T` and `T + 1h`, then the row `T` holds the instant values of `T` and the radiation of `T + 1h`, and the last time of the response produces no row.
- [x] AC-10 (FR-9): Given each violation of FR-9, then bronze holds the response, the chunk fails and quarantine, silver and the watermark are unchanged.
- [x] AC-11 (FR-10, D-10): Given an hour with a `null` among valid hours, then it is not stored or quarantined, a stored row for that hour keeps its values, and `route_counts` holds the skipped count of that (zone, chunk).
- [x] AC-12 (FR-10): Given an out-of-range or non-numeric value, then that hour goes to quarantine and the others reach silver.
- [x] AC-13 (FR-11): Given more than 5% of a chunk's hours quarantined, then bronze and quarantine are written, silver and the watermark are not, and the run fails naming the dataset, zone and share; exactly 5% succeeds.
- [x] AC-14 (FR-12, NFR-7): Given the same window and responses ingested twice, then silver is identical and no commit is added to silver, quarantine or watermarks.
- [x] AC-15 (FR-12): Given a changed value of one variable, when the window is ingested again, then the key has one row with the new value, `first_seen_at` unchanged, `revision_count` 1 higher.
- [x] AC-16 (FR-13): Given a regular run with future hours, then they reach silver and `covered_through` is `end` minus 1 hour; EIA and ENTSO-E watermark rows are unchanged.
- [x] AC-17 (FR-13): Given an older chunk, a disjoint backfill or a concurrent `MERGE`, then the watermark never moves backwards, and a disjoint chunk logs both values.
- [x] AC-18 (FR-14, D-8): Given a regular run in which two zones have no complete hour before `end`, also when they have future hours, then the other zones are committed, the run fails naming both, and their watermarks are unchanged.
- [x] AC-19 (FR-14, D-8): Given a backfill in which a zone has no data, then the run succeeds, warns and records the zone under `empty_zones`.
- [x] AC-20 (FR-15): Given a successful and a failed run, then each has one `ops.pipeline_runs` row with its status.
- [x] AC-21 (NFR-1, NFR-2): Given a client without a key, then requests are spaced by at least 1 second and retried as NFR-2 says, and no key parameter is sent.
- [x] AC-22 (NFR-3): Given a failure whose response or transport error quotes the URL or a `reason`, then neither appears in logs, errors or `ops.pipeline_runs`.
- [x] AC-23 (FR-16, D-15): Given the refactor, then all spec 002 and 003 unit and integration tests pass with no change other than import lines and the exceptions listed in `design.md`.
- [ ] AC-24 (D-14): Given the recorder fixtures, then the answers to OQ-1 to OQ-6 are recorded in `docs/sources.md` before the parser task starts (manual check).
- [x] AC-25 (D-14): Given a real backfill, a regular run and a rerun, then rows, rerun counts, revisions, watermarks and requests are recorded in `docs/sources.md` before PR3 is merged (manual check).
- [x] AC-26 (FR-14, D-10): Given a (zone, chunk) in which every hour has a `null`, then its watermark does not advance, and in a regular run the zone is named by the end-of-run no-data check.

## 6. Open questions

Each is answered by the recorder (R), the real run (S) or a human decision (D).

- **OQ-1 (R):** Decided -> D-17 (fallback rule), D-20 (not applied). Does the Forecast API return `wind_speed_100m`? Its documentation lists 10, 80, 120 and 180 m; only the Historical Forecast page lists 100 m. If it does not, or returns only `null`, D-17 applies.
- **OQ-2 (R):** Decided -> D-23. What is the earliest date with all five variables for each point? Documentation says "around 2022" on one line and "2021 or 2022" on another. What does a date before it return (400, or `null`s)?
- **OQ-3 (R):** Decided -> D-3 (`start_hour` / `end_hour` for both modes), D-19. Asked of the recorder: both hosts accept them, and whether `end_hour` is inclusive.
- **OQ-4 (R, S):** Decided -> D-24 (host agreement), D-28 (past hours change between runs). Do past hours change between runs on the Forecast API, and do the two hosts return the same values for the same past hours? The documentation says forecast data is stitched run by run and does not answer either.
- **OQ-5 (R):** Decided -> D-22. How are missing data and errors answered: `null`, a shorter array, or HTTP 400 `{"error": true, "reason": ...}` (documented for wrong parameters)? How recent is the last past hour on the historical host?
- **OQ-6 (R):** Decided -> D-21. What are the exact unit strings in `hourly_units`?
- **OQ-7 (D):** Decided -> D-26. Keep `best_match`, or pin a model per zone?
- **OQ-8 (D):** Decided -> D-27. Does one request count as one call against the limits, or is it weighted by variables and time range? Not stated in the pages read. No effect at this volume.
- **OQ-9 (D):** Decided -> D-18. The terms list "commercial products or promotional activities" as commercial use. Is a public portfolio project non-commercial?

**Blocks implementation:** nothing. The recorder answered what the parser needed (D-19 to D-23).
