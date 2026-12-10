# 002 — EIA ingestion: Requirements

## 1. Goal and scope

Ingest hourly US grid data from the EIA API v2 into bronze and silver, so that later specs can compare when and where electricity is cleanest. Re-running any window must give the same result.

**In scope**
- Routes `region-data`, `fuel-type-data` and `interchange-data`, with `frequency=hourly`.
- Respondents CISO and ERCO, confirmed in the EIA respondent facet list on 2026-12-04.
- Bronze (raw payloads), silver (typed, merged), quarantine and watermarks.
- Backfill of any window with `--start` / `--end`.
- Amended 2026-12-04: a minimal `ops.pipeline_runs` table, one row per run (D-33).

**Out of scope**
- `frequency=local-hourly` and the `retail-sales` route.
- Other respondents, ENTSO-E, Open-Meteo, gold models and scheduling.
- Amended 2026-12-04: `ops.dq_results` is out of scope (gold spec).
- Amended 2026-12-04: deletes are not handled: a row removed upstream stays in silver (known limitation).
- Amended 2026-12-04: a command that rebuilds silver from bronze is Future; the parser still works from bronze payload bytes.
- Amended 2026-12-04: per-series freshness (detecting one series that stops reporting) is Future, deferred to the orchestration spec (D-37).
- Amended 2026-12-04: detecting series or respondents that stop publishing is per-series freshness over silver, required in the orchestration spec (OQ-17, OQ-18).

## 2. Decisions

"Basis" is the evidence behind each decision; `sources.md` is `docs/sources.md`.

| # | Topic | Decision | Basis |
|---|---|---|---|
| D-1 | Respondents | Two respondents, CISO and ERCO, confirmed in the EIA respondent facet list on 2026-12-04. | Codes confirmed in the respondent facet list, observed 2026-12-04. |
| D-2 | Frequency | `hourly` only; `local-hourly` is out of scope | `local-hourly` returned HTTP 500 once, observed 2026-12-04 (`sources.md`, EIA finding 10) |
| D-3 | Routes | `region-data`, `fuel-type-data`, `interchange-data`; `retail-sales` is out of scope | All three returned HTTP 200, observed 2026-12-04 (`docs/spikes/001-findings.md`) |
| D-4 | Forecasts | Forecast rows (`DF`, future periods) share the table with realised rows; a flag column tells them apart | `DF` has future timestamps (`sources.md`, EIA finding 2) |
| D-5 | Window | Ours is `[start, end)`; send EIA `end` = window end minus 1 hour. Amended 2026-12-04: the window is in physical hours (hour starts) and EIA labels are hour-ending (D-28). Send EIA `start` = window start plus 1 hour and `end` = window end, both as labels and both treated as inclusive. `start` inclusivity is not verified for any route until the AC-3 fixtures; `end` inclusivity was observed once, on one query (`sources.md`, EIA `start` / `end`). | EIA returns the `end` period inclusive, observed 2026-12-04 (`sources.md`, EIA `start` / `end`) |
| D-6 | Retry | `tenacity` with backoff for HTTP 429, 500 and 503; dependency added in the code task, not in this spec. Amended 2026-12-04: retry on HTTP 429, 500, 502, 503 and 504, on timeouts and on connection errors; 5 attempts in total; exponential backoff with jitter between 1 and 60 seconds; `Retry-After` is honoured, capped at 60 seconds. | Decision, 2026-12-04 |
| D-7 | Rate limit | Client-side throttle, well under about 9,000 requests per hour and 5 per second. Amended 2026-12-04: the throttle is per process. Concurrent runs are not supported; single-flight is the orchestrator's job. | EIA FAQ (`sources.md`, EIA finding 3) |
| D-8 | Sorting | The ingestion sorts explicitly | Response is newest first, observed 2026-12-04 (`sources.md`, EIA finding 11) |
| D-9 | Pagination | `length` up to 5,000 rows; advance `offset` until `total` is reached | EIA documentation (`sources.md`, EIA finding 1) |
| D-10 | Watermarks | Per series identity of each route: (respondent, type) for region-data; (respondent, fueltype) for fuel-type-data; (fromba, toba) for interchange-data. Amended 2026-12-04: `interchange-data` is filtered by `fromba` in the configured respondents only (`fromba` taken as the reporting balancing authority, positive value = export). Both readings are not verified until a fixture or an EIA source shows them. Amended 2026-12-04: watermarks are no longer per series: there is one per realised stream, keyed by (source, route, respondent) (D-38). Natural keys and the `fromba` filter are unchanged. | `sources.md`, EIA finding 2 |
| D-11 | Reprocessing | Re-pull the last 72 hours; merge on the route's natural key: (respondent, type, period) for region-data; (respondent, fueltype, period) for fuel-type-data; (fromba, toba, period) for interchange-data; plus a value hash. Amended 2026-12-04: the period in each natural key is `period_start_utc` (D-28). | ADR-0005 |
| D-12 | Secrets | `api_key` is never written to bronze; each route is checked before raw payloads are stored. Amended 2026-12-04: the check covers the key in raw, URL-encoded and base64 form. Amended 2026-12-04: the base64 check covers all three alignments (the key prefixed with 0, 1 or 2 bytes, boundary characters trimmed), so a key embedded in a longer encoded text is found. | Key not observed in 10 responses on 2026-12-04 (`sources.md`, EIA finding 7) |
| D-13 | Tests | Fixtures recorded once with the key removed; `respx` tests, as in the credentials check. Amended 2026-12-04: see D-35 for the recorder. | Decision, 2026-12-04 |
| D-14 | Validation | `pydantic` v2 for the EIA response envelope and rows. Already a dependency in `pyproject.toml` (`pydantic>=2.14.4`); no new dependency. | Decision, 2026-12-04 |
| D-15 | Logging | `structlog` with JSON output, as already used in the project | Decision, 2026-12-04 |
| D-16 | Series types (OQ-5) | `region-data` ingests types `D`, `DF` and `NG`. `TI` stays out of scope. | 2026-12-04 |
| D-17 | Reprocessing window (OQ-9) | A regular run re-pulls the last 72 hours counted back from the run time. A backfill also re-pulls the 72 hours before its own window. Amended 2026-12-04: D-29 defines the window of a regular run. A backfill's effective window is [start minus 72 hours, end). Amended 2026-12-04: a backfill whose `end` is later than now floored to the hour is rejected (D-39). | 2026-12-04 |
| D-18 | Forecast horizon (OQ-10) | A regular run requests `DF` for the 72 hours after the run time. Amended 2026-12-04: `DF` is a separate request. In a regular run it goes up to the run's `end` (the run time floored to the hour) plus 72 hours. In a backfill, `DF` is requested only within the window. | 2026-12-04 |
| D-19 | Value hash (OQ-2) | The value hash is only a change detector; it is not part of the match key. | 2026-12-04 |
| D-20 | Watermark definition (OQ-3) | docs/design-doc.md section 4 defines watermarks per series identity (see D-10). Amended 2026-12-04: watermarks are keyed as in D-38; `docs/design-doc.md` is to be updated again. | 2026-12-04 |
| D-21 | Past forecasts (OQ-6) | A `DF` row stays `DF` after its period passes; the realised value arrives in a separate `D` row for the same period. | 2026-12-04 |
| D-22 | Silver tables (OQ-7) | One silver table per route. | 2026-12-04 |
| D-23 | Window alignment (OQ-11) | A window that is not aligned to the hour is rejected. | 2026-12-04 |
| D-24 | Sort order (OQ-13) | Sort explicitly by `period` ascending, with the facet columns as tie-breakers. | 2026-12-04 |
| D-25 | Throttle and retry limits (OQ-14) | 1 request per second, 5 attempts, maximum backoff 60 seconds. | 2026-12-04 |
| D-26 | Retryable errors (OQ-15) | Retry timeouts and connection errors as well; do not retry 4xx codes other than 429. Amended 2026-12-04: 502 and 504 are retried as well as the statuses in D-6; every other 4xx or status is not retried. Full rule in D-6. | 2026-12-04 |
| D-27 | Echoed key (OQ-16) | A route that echoes the key fails the run; nothing is written. Amended 2026-12-04: the echo is searched in raw, URL-encoded and base64 form, in all pages of a chunk before anything is written. The run aborts and nothing from that chunk is written; chunks committed earlier stay (D-31). | 2026-12-04 |
| D-28 | Period convention (OQ-8) | The API period marks the end of the hour, as in the EIA-930 published files. Amended 2026-12-04: bronze keeps the raw `period` label. Silver stores `period_start_utc` = `period` minus 1 hour. Established for `region-data`, `D`, CISO only; see D-36 for the other routes. | docs/spikes/002-period-convention.md, test on 2026-12-04 (8 of 8 hours matched). |
| D-29 | Regular run | `gridcarbon ingest eia` without `--start` / `--end`. `end` = now floored to the hour (UTC). `start` = the earlier of (oldest realised watermark plus 1 hour) and (`end` minus 72 hours). With no watermark the run fails and asks for an explicit backfill. With a gap of more than 7 days it fails and asks for a backfill. A backfill's effective window is [start minus 72 hours, end). Requested and effective windows are both logged. Amended 2026-12-04: D-37 defines which watermarks give `start` and how the gap is measured. Amended 2026-12-04: "oldest realised watermark" means the minimum `covered_through` (D-37, D-38). | Decision, 2026-12-04 |
| D-30 | Nulls and duplicates | A null value is valid and reaches silver as NULL. Quarantine holds records that fail validation and conflicting duplicates (same natural key, different values in one batch). Exact duplicates collapse. A response envelope that fails validation fails the chunk and is not quarantined. | Decision, 2026-12-04 |
| D-31 | Unit of work | (route, chunk of at most 7 days). All pages of a chunk are fetched and checked (row count equals `total`, no echoed key) before anything is written. Write order per chunk: bronze, then silver `MERGE`, then watermark. Amended 2026-12-09: the write order per chunk is bronze -> quarantine -> D-51 guard -> silver -> watermark (FR-7 amended, D-51 in design.md). | Decision, 2026-12-04 |
| D-32 | Revision metadata | Silver has `first_seen_at`, `last_updated_at` and `revision_count`, all left out of the change predicate. | Decision, 2026-12-04 |
| D-33 | Operational scope | A minimal `ops.pipeline_runs` is in scope. `dq_results` is out (gold spec). Rows deleted upstream are a known limitation. A rebuild-from-bronze command is Future; the parser works from bronze payload bytes. | Decision, 2026-12-04 |
| D-34 | Dependencies | `tenacity` and `arro3-core>=0.9.1` as explicit runtime dependencies (`arro3-core` is imported directly, so it must not rely on a transitive install). No `pyarrow` (revisit in the gold spec). No `tzdata`: `src/` never uses `ZoneInfo` with a zone name; it uses `datetime.UTC` and Arrow `timestamp[us, UTC]`. | Decision, 2026-12-04 |
| D-35 | Fixture recorder | A recorder script writes response bodies and the request parameters without the key. It fails if the key appears in any byte to be written, raw, URL-encoded or base64. Fixtures pass gitleaks before commit. The human runs it with the real key; this step answers OQ-12 and closes AC-3 and AC-11. | Decision, 2026-12-04 |
| D-36 | Other routes' period | For `fuel-type-data`, a fixture test checks that `region-data` `NG` at label L equals the sum of `fuel-type-data` at label L for the same respondent. This equality is not verified yet. The `interchange-data` convention stays not verified (assumed hour-ending). Amended 2026-12-09: EIA publishes each fuel-type value as an integer MWh and rounds NG independently, so equality holds within 1 MWh. For every label L in the fixtures, \|NG(L) - sum of fuel types(L)\| <= 1 MWh, and for every neighbour hour present in the fixtures, \|NG(L) - sum(L±1h)\| > 1 MWh; L must be the unique closest match. Observed on the T4 fixtures: differences 0 at 2 of 6 (respondent, hour) pairs and ±1 at 4; neighbour gaps 700 to 1,200 MWh (docs/sources.md). | Decision, 2026-12-04 |
| D-37 | Regular-run start (OQ-17) | For each configured (route, respondent), take the newest realised watermark across its series; `start` = the minimum of those plus 1 hour, still capped by `end` minus 72 hours and by the 7-day gap rule (gap = `end` minus that minimum plus 1 hour). A pair with no realised watermark fails the run. Forecast watermarks never take part. One series that stops reporting is not detected by ingestion; a whole respondent that stops in a route still fails after 7 days, by design. Amended 2026-12-04: superseded in part by D-38. `start` = the minimum, over configured (route, respondent), of `covered_through` plus 1 hour, capped by `end` minus 72 hours. A pair with no watermark fails and asks for a backfill. The gap is `end` minus (that minimum plus 1 hour); more than 7 days fails, exactly 7 days passes. A respondent that stops publishing no longer fails ingestion. | Decision, 2026-12-04 |
| D-38 | Contiguous watermark | A watermark means "contiguously covered up to". A chunk advances a series watermark only if the chunk's effective start is at or before the current watermark plus 1 hour; with no watermark, the chunk sets it. A backfill disjoint ahead of the watermark still writes bronze, silver and quarantine, leaves the watermark unchanged and logs a warning with both values. Amended 2026-12-04: a watermark is coverage, not a value. Its key is the realised stream (source, route, respondent) and its value `covered_through` is the start of the last hour fetched and merged. There are no per-series and no forecast watermarks; `DF` is always re-pulled by window. A chunk sets `covered_through` to its effective end minus 1 hour only after its silver `MERGE` succeeds, and only if there is no watermark or the chunk's effective start is at or before `covered_through` plus 1 hour. It never regresses. A disjoint chunk writes bronze, silver and quarantine, leaves the watermark unchanged and logs a warning with both values. Coverage advances even when the response has no values for some or all series; fetch completeness is enforced by the `total` check. | Decision, 2026-12-04 |
| D-39 | Future backfill end (OQ-19) | A backfill whose `--end` is later than now floored to the hour (UTC) is rejected before any request, with a clear error. An `--end` equal to that hour is accepted. Hours up to now that EIA has not published yet are covered by the 72-hour re-pull of every regular run. `DF` requests beyond `end` never touch watermarks. | Decision, 2026-12-04 |

## 3. Functional requirements

- FR-1: The system shall ingest the three routes in D-3 for the configured respondents, through the `gridcarbon` CLI.
  - Amended 2026-12-04: for `interchange-data`, "configured respondents" selects `fromba` only (D-10).
- FR-2: The command shall accept `--start` / `--end` in UTC as `[start, end)` and send EIA an `end` one hour before the window end.
  - Amended 2026-12-04: the window is in hour starts. Send EIA `start` = window start plus 1 hour and `end` = window end (D-5). Without `--start` / `--end` the command is a regular run (D-29); giving only one of the two is an error.
  - Amended 2026-12-04: an `--end` later than now floored to the hour (UTC) is an error (D-39).
- FR-3: Every data request shall send `frequency=hourly` and an explicit sort.
- FR-4: The system shall request pages of at most 5,000 rows until `total` is reached. If fewer rows than `total` are collected, the run shall fail.
  - Amended 2026-12-04: the collected row count must equal `total`, otherwise the chunk fails; nothing from a failed chunk is written (D-31).
- FR-5: Bronze shall store each payload exactly as received, append-only, with the ingestion metadata listed in ADR-0005.
- FR-6: Silver shall hold typed values (EIA returns them as strings) and timezone-aware UTC periods.
  - Amended 2026-12-04: silver stores `period_start_utc` = `period` minus 1 hour; bronze keeps the raw label (D-28).
- FR-7: Records that fail validation shall go to quarantine without stopping the run.
  - Amended 2026-12-04: null values are valid, exact duplicates collapse and conflicting duplicates are quarantined; an invalid envelope fails the chunk (D-30).
  - Amended 2026-12-09: Records that fail validation shall go to quarantine without stopping the run, unless more than 5% of the records read in a (route, chunk) are quarantined, invalid records and conflicting duplicates together; then the chunk fails after bronze and quarantine are written and before the silver `MERGE` and the watermark advance, and the run fails (D-51).
- FR-8: Silver shall be written with `MERGE` on the natural key. An existing row shall be updated only when its value hash changed.
- FR-9: Forecast and realised rows shall share one table, and a flag column shall tell them apart.
- FR-10: Each regular run shall also re-pull the last 72 hours.
  - Amended 2026-12-04: a regular run covers the window in D-29, which includes at least the last 72 hours.
- FR-11: Watermarks shall be kept per series identity of each route (see D-10). A forecast shall not advance the watermark of a realised series, and no watermark shall move backwards.
  - Amended 2026-12-04: a watermark is the highest `period_start_utc` of its series that has a non-null value.
  - Amended 2026-12-04: a watermark means "contiguously covered up to" and advances only under D-38.
  - Amended 2026-12-04: replaces the two rules above: one watermark per realised stream (source, route, respondent), holding `covered_through`; no per-series or forecast watermarks; it advances under D-38 and never moves backwards.
- FR-12: Each ingestion run shall be recorded in `ops.pipeline_runs`, with its status, windows, per-route counts and an error summary without secrets (added 2026-12-04, D-33).

## 4. Non-functional requirements

- NFR-1 (throttling): A client-side throttle shall keep all EIA requests, including retries, under both limits in D-7.
  - Amended 2026-12-04: the guarantee holds for one process; concurrent runs are not supported (D-7).
- NFR-2 (retry): HTTP 429, 500 and 503 shall be retried with backoff, up to a fixed number of attempts. HTTP 400 shall not be retried.
  - Amended 2026-12-04: retry rules are those in D-6: 429, 500, 502, 503, 504, timeouts and connection errors; 5 attempts in total; no retry for other statuses.
- NFR-3 (secrets): The API key shall not appear in bronze, ingestion metadata, fixtures, logs or exception messages.
- NFR-4 (logs): Log lines shall be JSON and carry `run_id`, `source`, `window_start` and `window_end`. Request URLs shall not be logged.
  - Amended 2026-12-04: `window_start` / `window_end` are the effective window; a backfill also logs the requested window. Fields not yet known are omitted (spec 001, FR-4).
- NFR-5 (tests): CI shall never call the real EIA API.

## 5. Acceptance criteria

- [x] AC-1: Given the EIA respondent facet list, when the configured codes are compared with it, then every code is present (manual check).
  Checked on 2026-12-04: CISO and ERCO are in the respondent facet list (83 codes).
  Checked by the facet list check above (manual).
- [x] AC-2: Given the window [00:00, 03:00) run as a backfill, when it is ingested, then the request end is hour 02, periods 00, 01 and 02 are stored, and re-pulled rows from the 72 hours before 00:00 leave silver unchanged when their values have not changed.
  - Amended 2026-12-04: given the backfill [00:00, 03:00), the request has `start` label 01 and `end` label 03, silver gets `period_start_utc` 00, 01 and 02 (labels 01, 02, 03), and re-pulled rows from the 72 hours before 00:00 leave silver unchanged when their values have not changed.
  - Amended 2026-12-10: the label mapping applies to the requested window itself. A backfill's request starts 72 h earlier (D-17), so for a backfill of [00:00, 03:00) the rows of that window carry labels 01 to 03 and period_start_utc 00:00 to 02:00, while the request's start label is 72 h earlier. 'Re-pulled rows unchanged' is shown by a later run over the same hours.
- [x] AC-3: Given a fixture for each route, when its boundary periods are checked, then the inclusive `end` in D-5 is confirmed for that route.
  - Amended 2026-12-04: the fixtures confirm for each route that both `start` and `end` are inclusive.
  Checked by `test_ac3_start_and_end_are_inclusive_and_nothing_outside_is_returned`, `test_ac3_covers_all_three_routes` (one recorded window).
- [x] AC-4: Given a response whose `total` exceeds one page, when it is ingested, then every row is stored once; if a page is missing, the run fails.
  Checked by `test_a_multi_page_response_stores_every_row_once`, `test_a_count_that_does_not_match_total_fails_the_chunk`.
- [x] AC-5: Given the same window and the same responses, when it is ingested twice, then the silver contents are identical.
  Checked by `test_rerunning_a_window_changes_nothing_but_bronze_and_runs`, `test_insert_rerun_and_revision`.
- [x] AC-6: Given a revised value inside the last 72 hours, when the next run ends, then silver has one row for that key, with the new value.
  Checked by `test_backfill_regular_run_rerun_and_revision`, `test_a_revised_value_updates_exactly_that_row`.
- [x] AC-7: Given realised and `DF` rows, when they are ingested, then the flag tells them apart and the `DF` rows leave the realised watermark unchanged.
  - Amended 2026-12-04: the flag tells them apart, and the `DF` request writes no watermark and changes none.
  Checked by `test_the_flag_tells_forecast_rows_from_realised_ones_in_one_table`, `test_the_forecast_stream_changes_no_watermark`.
- [x] AC-8: Given HTTP 429, 500 or 503 followed by 200, when a request is made, then it succeeds after backoff; given HTTP 400, it fails without a retry.
  - Amended 2026-12-04: 502, 504, a timeout and a connection error followed by 200 also succeed; after 5 failed attempts the request fails; a `Retry-After` above 60 seconds waits 60.
  Checked by `test_a_retryable_status_then_200_succeeds`, `test_a_timeout_or_connection_error_then_200_succeeds`, `test_any_other_status_fails_without_a_retry`, `test_five_failed_attempts_fail_the_request`, `test_retry_after_replaces_the_backoff_and_is_capped`.
- [x] AC-9: Given a burst of requests, when the throttle is active, then the measured rate stays under the configured limit.
  Checked by `test_a_burst_of_requests_starts_at_most_once_per_second`, `test_retries_are_throttled_too` (fake clock).
- [x] AC-10: Given a fake API key, when a run succeeds or fails, then the key is absent from bronze, logs and exception messages.
  Checked by `test_backfill_regular_run_rerun_and_revision`, `test_failed_runs_are_recorded_and_write_no_data`, `test_the_key_is_not_in_what_is_written`, `test_a_transport_error_quoting_the_url_leaks_nothing`.
- [x] AC-11: Given one real response per route, when it is searched for the API key, then the result is recorded in `docs/sources.md` before that route writes to bronze (manual check).
  Checked by `docs/sources.md`, "Recorder run (spec 002, T4)" (manual).
- [x] AC-12: Given an invalid record among valid ones, when they are ingested, then it goes to quarantine and the valid ones reach silver.
  - Amended 2026-12-09: holds for a chunk at or under the D-51 threshold (at most 5% of the records read quarantined).
  Checked by `test_an_invalid_record_is_quarantined_and_the_valid_ones_are_kept`, `test_valid_rows_reach_silver_when_one_record_is_quarantined`.
- [x] AC-13: Given realised watermarks, when a regular run is planned, then `end` is now floored to the hour and `start` follows D-29; with no watermark it fails and asks for a backfill (D-29).
  - Amended 2026-12-04: `start` is the earlier of (the minimum, over configured (route, respondent), of the newest realised watermark, plus 1 hour) and (`end` minus 72 hours); forecast watermarks and an older series next to a newer one in the same pair do not change it; a pair with no realised watermark fails (D-37).
  - Amended 2026-12-04: given `covered_through` per (route, respondent), `start` is the earlier of (the minimum `covered_through` plus 1 hour) and (`end` minus 72 hours); a configured pair with no watermark fails and asks for a backfill (D-37, D-38).
  Checked by `test_regular_start_uses_the_minimum_coverage_over_routes_and_respondents`, `test_regular_with_one_pair_missing_fails_and_names_that_pair`, `test_regular_end_is_now_floored_to_the_utc_hour`.
- [x] AC-14: Given a gap of more than 7 days, when a regular run is planned, then it fails before any request and writes nothing to bronze, silver or watermarks (D-29).
  - Amended 2026-12-04: the gap is `end` minus (the D-37 minimum plus 1 hour); more than 7 days fails and exactly 7 days passes.
  - Amended 2026-12-04: the gap is `end` minus (the minimum `covered_through` plus 1 hour); more than 7 days fails and exactly 7 days passes.
  Checked by `test_regular_gap_of_exactly_7_days_is_accepted`, `test_regular_gap_of_7_days_plus_1h_fails_and_asks_for_a_backfill`, `test_a_planning_error_makes_no_request_and_writes_no_data`.
- [x] AC-15: Given a regular run, `DF` is a separate request up to `end` plus 72 hours; given a backfill, no `DF` request goes past the window (D-18).
  Checked by `test_forecast_is_a_separate_request_up_to_72_hours_after_a_regular_run`, `test_backfill_forecast_request_stays_within_the_window`.
- [x] AC-16: Given an `interchange-data` request, it filters by `fromba` only (D-10).
  Checked by `test_interchange_is_filtered_by_fromba_only`.
- [x] AC-17: Given a response that holds the key raw, URL-encoded or base64, when its chunk is fetched, then the run aborts, nothing from that chunk is written and earlier chunks stay (D-27, D-31).
  - Amended 2026-12-04: this includes a base64 occurrence embedded in a longer encoded text, at each of the three alignments (D-12).
  Checked by `test_base64_key_is_found_at_every_alignment`, `test_an_echoed_key_aborts_whatever_the_status`, `test_an_echoed_key_in_chunk_two_keeps_chunk_one_only`.
- [x] AC-18: Given null values, exact duplicates and conflicting duplicates, then nulls reach silver as NULL, exact duplicates give one row and conflicting records go to quarantine; running again adds no quarantine rows (D-30).
  - Amended 2026-12-09: holds for a chunk at or under the D-51 threshold (at most 5% of the records read quarantined).
  Checked by `test_conflicting_duplicates_are_quarantined_and_nulls_reach_silver_as_null`, `test_exact_duplicates_across_pages_collapse`.
- [x] AC-19: Given an invalid envelope or a failed page, then nothing from that chunk is written (D-30, D-31).
  Checked by `test_an_invalid_envelope_writes_nothing_from_its_chunk`, `test_a_failed_page_writes_nothing_from_its_chunk`.
- [x] AC-20: Given a new row, a rerun and then a revision, then `first_seen_at` never changes, and `last_updated_at` and `revision_count` change only on the revision (D-32).
  Checked by `test_the_same_window_twice_inserts_and_updates_nothing`, `test_a_revised_value_updates_exactly_that_row`.
- [x] AC-21: Given a newer watermark, when an older value or a concurrent commit arrives, then the watermark does not move backwards and the conflicting write is retried (FR-11).
  - Amended 2026-12-04: given a larger `covered_through`, when an older chunk or a concurrent commit arrives, then it does not move backwards, and the conflicting write rereads, re-applies the D-38 rule and is retried.
  - Amended 2026-12-09 (D-43): given a larger `covered_through`, when an older chunk or a concurrent `MERGE` arrives, then it does not move backwards, and the conflicting write rereads, re-applies the D-38 rule and is retried.
  Checked by `test_a_concurrent_newer_value_forces_a_reread_and_is_kept` (`tests/unit/test_ops_watermarks.py`) and `test_two_writers_of_one_watermark_keep_the_newer_value` (`tests/integration/test_ops.py`).
- [x] AC-22: Given a successful run and a failed run, then each has one `ops.pipeline_runs` row with its status and no secret (FR-12).
  Checked by `test_a_successful_run_has_one_row`, `test_a_failed_run_has_one_row_without_the_message_or_a_secret`, `test_failed_runs_are_recorded_and_write_no_data`.
- [x] AC-23: Given the sources under `src/`, when they are searched for `ZoneInfo(`, then there is no match (D-34).
- [x] AC-24: Given a response holding a fake key raw, URL-encoded or base64, when the recorder processes it, then it fails and writes nothing (D-35).
  Checked by `test_echoed_key_fails_and_writes_nothing`.
- [x] AC-25: Given recorded fixtures, `region-data` `NG` at label L equals the sum of `fuel-type-data` at label L for the same respondent (D-36).
  - Amended 2026-12-09: EIA publishes each fuel-type value as an integer MWh and rounds NG independently, so equality holds within 1 MWh. For every label L in the fixtures, |NG(L) - sum of fuel types(L)| <= 1 MWh, and for every neighbour hour present in the fixtures, |NG(L) - sum(L±1h)| > 1 MWh; L must be the unique closest match. Observed on the T4 fixtures: differences 0 at 2 of 6 (respondent, hour) pairs and ±1 at 4; neighbour gaps 700 to 1,200 MWh (docs/sources.md).
  Checked by `test_ac25_ng_equals_the_fuel_type_sum_at_the_same_label`, `test_ac25_fails_when_the_fuel_types_are_one_hour_off` (one recorded window).
- [x] AC-26: Given a series watermark, when a backfill disjoint ahead of it is ingested, then bronze, silver and quarantine are written, the watermark is unchanged and a warning logs both values; when a contiguous chunk is ingested, the watermark advances; with no watermark, the chunk sets it (D-38).
  - Amended 2026-12-04: "series watermark" means the stream watermark (source, route, respondent). A contiguous chunk advances it to the chunk's effective end minus 1 hour, also when the response has no values, including across the chunks of one run; a chunk whose silver `MERGE` fails does not advance it.
  Checked by `test_a_disjoint_backfill_writes_the_data_and_leaves_the_watermarks`, `test_a_contiguous_chunk_advances`, `test_the_first_chunk_sets_one_watermark_per_respondent`, `test_a_failing_step_stops_the_run_before_every_later_step`, `test_a_chunk_without_values_still_advances`, `test_the_chunks_of_one_run_advance_to_the_end_of_the_window`.
- [x] AC-27: Given a backfill whose `--end` is later than now floored to the hour (UTC), when it is planned, then it is rejected with a clear error before any request; an `--end` equal to that hour is accepted (D-39).
  Checked by `test_backfill_end_one_hour_after_the_current_hour_is_rejected`, `test_backfill_end_equal_to_the_current_hour_is_accepted`, `test_a_planning_error_makes_no_request_and_writes_no_data`.
- [x] AC-28 (D-51): Given a (route, chunk) where more than 5% of the records read are quarantined, when it is ingested, then bronze and quarantine are written, nothing from that chunk reaches silver, the watermark does not advance, and the run fails with an error naming the route and the share; a chunk at exactly 5% succeeds.
  Checked by `test_the_quarantine_share_guard`, `test_a_share_at_or_under_five_percent_passes`.

## 6. Open questions

Decided items are recorded in section 2 with their D number. OQ-12 stays open; fixtures answer it during implementation. Amended 2026-12-04: OQ-12 now also covers `start` inclusivity and is answered by the recorder (D-35). OQ-17 is new and open. Amended 2026-12-04: OQ-17 is decided (D-37); OQ-18 is new and open. Amended 2026-12-04: OQ-18 is decided (D-38); OQ-19 is new and open. Amended 2026-12-04: OQ-19 is decided (D-39).

### OQ-1: decided (D-10, D-11); facet names verified 2026-12-04

Does the key (respondent, type, period) fit `fuel-type-data` and `interchange-data`? Their facets were verified on 2026-12-04 (see D-10 and D-11), and a key that is too narrow would merge distinct rows.

- Proposed: the natural key includes every facet dimension of each route. Verify the facet names from the route metadata before finalising; do not guess them. Applied: D-10 and D-11 use these keys.
- Amended 2026-12-04: the facet check is recorded here only; `docs/sources.md` (EIA finding 12) still marks the facets as to be verified.

### OQ-2: decided (D-19)

Is the value hash only a change detector? FR-8 assumes so, as in ADR-0005. If it were part of the match key, each revision would add a duplicate row.

- Proposed: the value hash is only a change detector; it is not part of the match key.

### OQ-3: decided (D-20)

- Amended 2026-12-04: D-38 replaces the series-identity watermark.

`docs/design-doc.md` defines watermarks per (source, dataset, series type), without respondent. May it be updated to match D-10?

- Applied: docs/design-doc.md section 4 now uses series identity (D-20).

### OQ-4: decided (D-1); codes confirmed 2026-12-04; no third respondent

Are `CISO` and `ERCO` the correct codes, and is there a third respondent?

- Found: "California Independent System Operator (CISO)" and "Electric Reliability Council of Texas, Inc. (ERCO)" ([About the EIA-930 data](https://www.eia.gov/electricity/930-content/about.html), "Data notes", read 2026-12-04). Checked against the respondent facet list on 2026-12-04: 83 codes, both present.

### OQ-5: decided (D-16)

Should `region-data` ingest all four known types (`D`, `DF`, `NG`, `TI`)?

### OQ-6: decided (D-21)

Is a `DF` row still flagged as forecast once its period has passed?

- Proposed: a `DF` row stays `DF` after its period passes; the realised value arrives in a separate `D` row for the same period.

### OQ-7: decided (D-22)

Does "same table" mean one silver table per route, or one for all three?

- Proposed: one silver table per route.

### OQ-8: decided (D-28, amended 2026-12-04)

Does `period` mark the start or the end of the hour? (`sources.md`, EIA finding 6)

- Found: "Hourly data are published using the hour ending time reporting convention." ([About the EIA-930 data](https://www.eia.gov/electricity/930-content/about.html), "Time reporting", read 2026-12-04). The quote is about published data; whether the API `period` follows it is not confirmed.

- Amended 2026-12-04: settled for `region-data` by `docs/spikes/002-period-convention.md`; `fuel-type-data` is checked by AC-25 and `interchange-data` is not verified (D-36).

### OQ-9: decided (D-17, D-29)

Are the 72 hours counted back from the run time, the window end or the watermark? Do explicit backfills also re-pull them?

- Amended 2026-12-04: D-29 defines the regular-run window and D-17 the backfill window.

### OQ-10: decided (D-18, amended 2026-12-04)

How far into the future should a regular run request `DF`?

- Amended 2026-12-04: the horizon is counted from the run's floored `end`, in a separate request.

### OQ-11: decided (D-23)

Should a window that is not aligned to the hour be rejected or rounded?

- Proposed: reject it.

### OQ-12: answered by the recorder (D-35)

Do `fuel-type-data` and `interchange-data` paginate and treat `end` like `region-data`? To be answered by fixtures during implementation.

- Amended 2026-12-04: also asks whether `start` and `end` are inclusive on every route.
- Answered 2026-12-08: both routes paginate with `offset` / `length`, and `start` and `end` were inclusive on all three routes for the recorded window (`docs/sources.md`, "Recorder run (spec 002, T4)").

### OQ-13: decided (D-24)

Which sort keeps the row order stable across pages, when many rows share a `period`?

- Proposed: sort explicitly by `period` ascending, with the facet columns as tie-breakers.

### OQ-14: decided (D-25; retry details in D-6)

What throttle rate, number of attempts and maximum backoff should be used?

- Proposed: 1 request per second, 5 attempts, maximum backoff 60 seconds. 1 per second is 3,600 per hour, 40% of the limit in D-7.

- Amended 2026-12-04: 5 attempts in total, jittered backoff from 1 to 60 seconds, `Retry-After` capped at 60.

### OQ-15: decided (D-26, amended 2026-12-04)

Should timeouts and connection errors be retried too? D-6 covers only HTTP statuses.

- Proposed: retry timeouts and connection errors as well; do not retry 4xx codes other than 429.

- Amended 2026-12-04: 502 and 504 are retried too.

### OQ-16: decided (D-27, amended 2026-12-04)

If a route does echo `api_key`, should its payload be redacted or rejected?

- Decided: a route that echoes the key fails the run; nothing is written.

- Amended 2026-12-04: "nothing is written" applies to the chunk; earlier chunks stay.

### OQ-17: decided (D-37): what happens to a series that stops reporting?

D-29 starts from the oldest realised watermark. A series that stops reporting (for example a `toba` pair or a fuel type) keeps an old watermark, so after 7 days every regular run would fail, and a backfill could not advance it. Whether EIA series stop like this is not verified.

- Proposed (not applied): take the newest realised watermark per (route, respondent), then the oldest of those.

- Amended 2026-12-04: the proposal is adopted as D-37.
- Amended 2026-12-04: superseded by the coverage watermark (D-38): detecting series or respondents that stop publishing is per-series freshness over silver, required in the orchestration spec.

### OQ-18: decided (D-38, amended 2026-12-04): can D-38 stall a watermark at a chunk boundary?

D-38 compares each chunk's start with the watermark, and the watermark is the highest non-null period (FR-11). If a series has no value in the last hour of a chunk, the next chunk of the same run starts after the watermark plus 1 hour and does not advance it, nor does any later chunk, although every hour was fetched. If a whole respondent has a real hole longer than the reprocessing window, a backfill over the hole could not advance past it, and regular runs would keep failing. How often EIA data has such holes is not verified.

- Proposed (not applied): within one run, a chunk also counts as contiguous when it starts where the previous contiguous chunk of the same stream ended.

- Amended 2026-12-04: not adopted. The watermark is redefined as coverage (D-38), so null values and real outages cannot stall it.

### OQ-19: decided (D-39): can a backfill with a future `--end` move coverage past now?

D-38 sets `covered_through` from the chunk's end, not from data. A backfill whose `--end` is after the current hour would mark hours that have not happened as covered. The watermark never regresses, so the gap rule could then miss a later outage, and hours older than 72 hours would not be fetched again by regular runs.

- Proposed (not applied): reject a backfill whose `--end` is after the current hour floored (UTC).

- Amended 2026-12-04: the proposal is adopted as D-39.

### OQ-20: open: should the re-pull window be per route?

OQ-20 (2026-12-10): should the re-pull window be per route? Observed interchange publication lag ~2.2 days leaves ~18 h of margin under the 72 h re-pull (docs/sources.md, Real run). Decide with per-series freshness measurements (Chat F / orchestration spec).

### Blocks implementation

None. All blocking questions are decided.

Amended 2026-12-04: OQ-17 should be decided before the regular-run planner is implemented.

Amended 2026-12-04: OQ-17 is decided. OQ-18 should be decided before the watermark rule is implemented (tasks T2 and T9a).

Amended 2026-12-04: OQ-18 is decided. OQ-19 should be decided before tasks T2 and T9a.

Amended 2026-12-04: OQ-19 is decided.
