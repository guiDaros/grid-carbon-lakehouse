# 003 — ENTSO-E ingestion: Requirements

## 1. Goal and scope

Ingest European grid data from the ENTSO-E Transparency Platform into bronze and silver, so that later specs can compare when and where electricity is cleanest and cheapest. Re-running any window must give the same result.

**In scope**
- Zones DE-LU, FR and ES.
- Actual generation per production type (`documentType=A75`, `processType=A16`), actual total load (`A65`, `A16`) and day-ahead prices (`A44`).
- Bronze (raw XML), silver (typed, merged, native resolution), quarantine and watermarks.
- Backfill of any window with `--start` / `--end`.
- `ops.pipeline_runs`, as in spec 002.
- A refactor of the spec 002 code into neutral modules, without behaviour change (D-14).

**Out of scope**
- Cross-border flows (`A11`). Consumption-based carbon intensity is Future.
- Forecast documents and other zones.
- EIA changes beyond D-14, Open-Meteo, gold models (including hourly aggregation) and scheduling.
- `ops.dq_results` (gold spec).
- Deletes: a row removed upstream stays in silver (known limitation).
- A command that rebuilds silver from bronze (Future); the parser still works from bronze payload bytes.
- Per-series freshness over silver (orchestration spec).

**Known limitations**
- An hour published again at a different resolution keeps both versions in silver, because `resolution` is part of the key (D-9).
- A chunk with no data never advances a watermark (D-17), so a real upstream outage of 7 days or more that covers a whole chunk cannot be crossed: later chunks are disjoint, and regular runs fail on the 7-day gap. 003 has no override (D-24); a runbook note will describe the manual procedure.
- A wrong EIC code is HTTP 200 + 999, the same as no data (D-30). A regular run fails at the end (end-of-run check); a backfill with a wrong code writes nothing and succeeds, but it logs a warning and records the empty (dataset, zone) in `ops.pipeline_runs` (`empty_zones`, D-35). *(Added 2026-12-16; updated 2026-12-17.)*
- The integrity checks (D-18) cannot see a missing `TimeSeries` or `Period`, or points an `A03` response should have had but left out.

**Requirement on the gold spec**
- When an hour exists in more than one resolution, gold shall use the finest resolution that fully covers the hour (D-20).
- DE-LU day-ahead prices have two sequences for every interval, with different values (D-33). Gold shall choose one on purpose and say which. *(Added 2026-12-16; which one is open.)*

## 2. Decisions

"Basis" is the evidence behind each decision; `sources.md` is `docs/sources.md`. "002 D-n" is a decision of spec 002.

| # | Topic | Decision | Basis |
|---|---|---|---|
| D-1 | Zones | DE-LU, FR and ES. Their EIC codes are not decided here (OQ-1). | Decision, 2026-12-10 |
| D-2 | Documents | Actual generation per production type (`A75`, `processType=A16`), actual total load (`A65`, `A16`) and day-ahead prices (`A44`). | Decision, 2026-12-10; document codes in `sources.md`, ENTSO-E |
| D-3 | Cross-border flows | `A11` is a non-goal; consumption-based intensity is Future. | Decision, 2026-12-10 |
| D-4 | Architecture | As in spec 002. Per chunk: bronze (raw XML as received) -> quarantine -> quarantine-rate guard -> silver `MERGE` -> coverage watermark. A regular run and a backfill. | Decision, 2026-12-10; 002 D-31, D-51 |
| D-5 | Quarantine-rate guard | If more than 5% of the records read in a chunk are quarantined, the chunk fails before the silver `MERGE` and the watermark advance. | Decision, 2026-12-10; 002 D-51 |
| D-6 | Reprocessing | A regular run re-pulls the last 72 hours. 002 OQ-20 (window per dataset) applies here too and stays open. | Decision, 2026-12-10; ADR-0005 |
| D-7 | Gap and future end | A regular run with a gap of more than 7 days fails and asks for a backfill. A backfill with a future `--end` is rejected. | Decision, 2026-12-10; 002 D-29, D-39 |
| D-8 | Concurrency | One run per process; concurrent runs are not supported. | Decision, 2026-12-10; 002 D-7 |
| D-9 | Resolution | Silver keeps the native resolution: `period_start_utc` plus a `resolution` column (`PT15M`, `PT30M`, `PT60M`) that is part of the key. Hourly aggregation happens in gold (dbt), not in silver. This amends the project brief, which normalises resolution in silver. | Decision, 2026-12-10 |
| D-10 | Curve type | Curve type `A03` is expanded to explicit intervals (forward-fill) in silver, never beyond the declared end. | Decision, 2026-12-10; `sources.md`, ENTSO-E finding 3 (not yet verified on real payloads). **Amended 2026-12-16:** verified: every `TimeSeries` recorded is `A03` and omits repeated points (D-29). |
| D-11 | Watermarks | Request windows and coverage stay hour-aligned. The watermark table is unchanged: the dataset maps to `route` and the zone maps to `respondent`. | Decision, 2026-12-10; 002 D-38 |
| D-12 | Secrets | `securityToken` is a query parameter. Same key-echo protection as EIA (raw, URL-encoded, base64); never logged, never in errors; redirects are not followed. | Decision, 2026-12-10; 002 D-12, D-27, D-46 |
| D-13 | Rate limit | Target 1 request per second per process, the same throttle as EIA. The published limits are in D-26. | Decision, 2026-12-10 |
| D-14 | First task | A refactor without behaviour change moves into neutral modules: coverage (`Mode`, `Stream`, advance, outcomes, alignment helpers); the single-request HTTP core (throttle parameter, retry, no redirects, key echo, safe errors); the quarantine-rate guard; quarantine deduplication and `MERGE`. All spec 002 tests stay green. The same task fixes the stale D-41 note in `specs/002-eia-ingestion/design.md`. | Decision, 2026-12-10 |
| D-15 | Human steps | A recorder run with the real token (like spec 002 T4) comes before the parser: the parser task depends on it, including for `A03`. A real run comes before the CLI task is merged. | Decision, 2026-12-10 |
| D-16 | Day-ahead future hours (OQ-11) | A regular run requests `A44` up to `end` plus 48 hours (as EIA `DF` goes to `end` plus 72 hours). The `A44` watermark never advances beyond `end` minus 1 hour. A backfill requests `A44` only within its window. | Decision, 2026-12-10; 002 D-18 |
| D-17 | No data and coverage (OQ-5) | A chunk with no data never advances the watermark, in regular runs and backfills. In a regular run, a (dataset, zone) with no data over its whole window fails the run (when it is checked: D-23). Intervals at or after `end` (`A44`) do not count as data. Partial lag at the end of the window is accepted, as in spec 002. | Decision, 2026-12-10 |
| D-18 | Truncation and integrity | XML that does not parse fails the chunk. For each `Period`: curve `A01` has exactly interval / resolution points, one per position; curve `A03` positions start at 1 and fall inside the declared `timeInterval`, and forward-fill stops at the declared end. Any violation fails the chunk. | Decision, 2026-12-10 |
| D-19 | Natural key plan | The key is provisional: `A75` needs a direction column (generation or consumption, from the in or out domain); `A44` may need a series or sequence discriminator. The design proposes the key, the recorder evidence fixes it, and the parser task depends on it (OQ-10). **Amended 2026-12-16:** fixed by D-33; `A44` needs a `sequence`. | Decision, 2026-12-10 |
| D-20 | Mixed resolutions in gold | `resolution` stays in the silver key. When an hour exists in more than one resolution, gold uses the finest resolution that fully covers the hour. | Decision, 2026-12-10 |
| D-21 | What is a record (OQ-9) | A record is one published `Point`, counted before `A03` expansion. Forward-filled intervals never count toward the quarantine share. A `TimeSeries` with an invalid header quarantines all its points. | Decision, 2026-12-10; refines D-5 |
| D-22 | Bronze before parsing | Every HTTP 200 body that holds no echoed token and is valid UTF-8 is written to bronze before it is parsed: raw pages are evidence. XML that does not parse then fails the chunk and the bronze rows stay. A body that is not valid UTF-8 fails the chunk without bronze. This is deliberately stricter than spec 002, where an invalid JSON envelope fails before bronze. | Decision, 2026-12-10; as 002 T10a |
| D-23 | Failure handling | Technical failures (HTTP, XML, curve, quarantine-rate guard, write errors) stop the run at the first failure, as in spec 002. The no-data check of D-17 is evaluated at the end of the run, after every other chunk ran; the run then fails, naming each empty (dataset, zone). | Decision, 2026-12-10 |
| D-24 | Long upstream outages | A known limitation only: no coverage override in 003. An audited override is Future; a runbook note will describe the manual procedure. | Decision, 2026-12-10 |
| D-25 | Invalid `Period` header (OQ-14) | A `Period` without a usable `timeInterval` or `resolution` fails the chunk. | Decision, 2026-12-10 |
| D-26 | Limits and error codes (OQ-6) | 400 requests per minute. One official page enforces it per user account (token), the other per IP: both are binding. 1 request per second (60 per minute) is far below either. One year per request for generation, load and day-ahead prices (secondary source: apis.io rate-limit profile; not verified; low risk with 7-day chunks). 429 is the rate limit, 401 a missing or invalid token. No data is HTTP 200 + acknowledgement root + code 999; HTTP 400 + code 999 is a failed request (wrong parameters). Documented, not yet observed. Paging, compression and response size are not covered by these sources; the recorder observes them. **Amended 2026-12-16:** observed (D-34). HTTP 200 + acknowledgement + 999 for no data is observed (D-30). "HTTP 400 + code 999 is a failed request (wrong parameters)" is **not** observed: a wrong EIC code returned HTTP 200 + 999, the same as no data. 400 + 999 stays a failed request as a defensive rule, unobserved. | Decision, 2026-12-10; ENTSO-E help centre (`transparencyplatform.zendesk.com`): "API Rate Limit Part 1" (article 12783148966036) and the error-code table (article 15727773247124). The range limit comes from a secondary source (apis.io rate-limit profile), not read by the human in official docs. |
| D-27 | Fixture licence (OQ-13) | Raw ENTSO-E responses are not committed. The recorder writes them to the git-ignored `tests/fixtures/entsoe-raw/`. `tests/tools/sanitize_entsoe_fixtures.py` makes the committed fixtures in `tests/fixtures/entsoe/`: the XML bytes as received, except the text of every `<quantity>` and `<price.amount>`, which becomes a deterministic synthetic value (hash of case, series index and position) in the original format (integer or decimal, sign, number of digits and decimals). Structure, element order, timestamps, resolutions, curve types, positions, domains and header elements are unchanged. Each sanitized file has a `.meta.json` with `"sanitized": true`. Reason: the free re-use status of A75, A65 and A44 is not confirmed from the official list (a secondary source says the 12.1.D day-ahead prices are not on it); revisit before the public dashboard. Tests that need real magnitudes are out of scope for 003. | Decision, 2026-12-15 |
| D-28 | EIC codes and domains (OQ-1) | DE-LU `10Y1001A1001A82H`, FR `10YFR-RTE------C`, ES `10YES-REE------0`. Requests as in design.md "Requests", all accepted and returning data for the nine pairs: `A65` with `processType=A16` and `outBiddingZone_Domain`; `A75` with `A16` and `in_Domain` alone, which returns the zone's generation series (in domain) and consumption series (out domain); `A44` with `in_Domain` and `out_Domain` (same code), `contract_MarketAgreement.type=A01` and no `processType`. No parameter changed. | Observed 2026-12-16; `sources.md`, "ENTSO-E recorder run", the nine `<dataset>_<zone>` cases. Decision, 2026-12-16 |
| D-29 | Resolutions and curves (OQ-2) | In December 2026 every dataset and zone is `PT15M`, and every `TimeSeries` is curve `A03` with omitted points. One document can mix resolutions (DE-LU `A44`, 2025-09-30: one `PT60M` and five `PT15M` Periods), and a `TimeSeries` can hold more than one `Period`. The rules of D-9, D-10 and D-18 stand unchanged; a curve type other than `A01` or `A03` still fails the chunk. | Observed 2026-12-16; all data cases and `mtu_change_candidate_day_ahead_price_de_lu`. Decision, 2026-12-16 |
| D-30 | No-data answer (OQ-3) | No data is HTTP 200, uncompressed, root `Acknowledgement_MarketDocument`, one `Reason` with `code` 999. **An unknown EIC code returns the identical shape** (HTTP 200, 999), so status, root and code cannot tell a wrong code from a gap. FR-10's three-part test is kept, and so is "HTTP 400 is never no data", but 400 + 999 was never observed (what produces a 400 is unknown). The end-of-run check (D-17, D-23) is the only guard against a wrong code and exists in regular runs only: a backfill with a wrong code succeeds and writes nothing (known limitation). The reason text is not matched. | Observed 2026-12-16; `no_data_actual_load_de_lu_2017`, `bad_request_actual_load_invalid_domain`. Decision, 2026-12-16; amends D-26 |
| D-31 | Token echo (OQ-4) | No response echoed the token, in any of the three forms, acknowledgements included; none of the 16 saved bodies holds a `DOCTYPE`. D-12 and the `DOCTYPE` refusal stay as defence in depth. | Observed 2026-12-16; recorder check over 17 responses and 32 files. Decision, 2026-12-16 |
| D-32 | UTC, boundaries and clipping (OQ-7) | Every timestamp is UTC, `YYYY-MM-DDTHH:MMZ`; a 25-hour local day has 100 `PT15M` positions, all UTC. `periodEnd` is exclusive. `A65` and `A75` responses are clipped to the requested period. `A44` responses cover every whole local delivery day that overlaps the request, so they reach before `periodStart` and after `periodEnd`, and include tomorrow's day once published. Silver keeps every returned interval; coverage follows the requested chunk only (D-17). | Observed 2026-12-16; `dst_*`, `day_ahead_price_de_lu`, `day_ahead_price_de_lu_with_tomorrow`. Decision, 2026-12-16 |
| D-33 | Silver keys (OQ-10, D-19) | Key columns per table, always with `zone`, `period_start_utc` and `resolution`: `actual_load` nothing more; `generation_by_type` `psr_type` and `direction`; `day_ahead_price` `sequence`. `direction` is `generation` for a series with `inBiddingZone_Domain` and `consumption` for `outBiddingZone_Domain` (the same type appears in both, for example `B10`); `sequence` is the `classificationSequence_AttributeInstanceComponent.position` text (DE-LU: `1` and `2`, two different series for every interval), `""` when absent (FR, ES). `units` is `MAW` for load and generation and `EUR/MWH` (currency / price unit) for prices. `TimeSeries/mRID` is a running number and is not used. Both DE-LU sequences are kept in silver; which one gold uses is not decided here. | Observed 2026-12-16; `generation_by_type_*`, `day_ahead_price_de_lu`. Decision, 2026-12-16 |
| D-34 | Paging, compression, size (OQ-6) | No request paged, the 7-day `A75` probe included (17 series, one document). Data responses are gzip; acknowledgements are not compressed. Size at 15 minutes: that probe was 1.3 MB decoded (91 KB on the wire). The 7-day chunk (FR-5) stays. | Observed 2026-12-16; `*.meta.json`, recorder report. Decision, 2026-12-16 |
| D-35 | Backfill with a pair that has no data | A backfill in which a (dataset, zone) has no data over its whole effective window does not fail (the failure of D-17 and D-23 is for regular runs). The run logs one warning per such pair and records the zone names in `ops.pipeline_runs.route_counts`, under `empty_zones` in the counts of the dataset (present only when not empty), built from configuration values only. "No data" is as in D-17: no valid interval starting in `[chunk.start, min(chunk.end, end))` in any chunk of the pair. Watermarks are not touched. Reason: a wrong EIC code answers HTTP 200 + 999, exactly like a gap (D-30), and a backfill has no end-of-run check; without a trace a mistyped code writes nothing, succeeds and goes unnoticed. | Decision, 2026-12-17; D-30 |

## 3. Functional requirements

- FR-1: The system shall ingest the documents in D-2 for the zones in D-1, through `gridcarbon ingest entsoe`.
- FR-2: The command shall accept `--start` / `--end` in UTC as `[start, end)`. Without both it is a regular run; giving only one of the two is an error. A window not aligned to the hour is an error. An `--end` later than now floored to the hour (UTC) is an error before any request (D-7).
- FR-3: A backfill's effective window shall be [start minus 72 hours, end). Requested and effective windows shall both be logged.
- FR-4: A regular run shall set `end` to now floored to the hour (UTC) and `start` to the earlier of (the minimum, over configured (dataset, zone), of `covered_through` plus 1 hour) and (`end` minus 72 hours). A pair with no watermark fails the run and asks for a backfill. A gap of more than 7 days fails; exactly 7 days passes. `A44` is requested beyond `end` (FR-17).
- FR-5: The unit of work shall be (dataset, zone, chunk). A chunk is at most 7 days (D-26). Nothing is written until the response is fetched and checked for HTTP status 200, echoed token and valid UTF-8; then bronze is written, before parsing (D-22). The first technical failure fails the run and stops it; chunks already committed stay (D-23).
- FR-6: Bronze shall store each HTTP 200 response body that passes the FR-5 checks exactly as received, append-only, before it is parsed, with the ingestion metadata listed in ADR-0005. The stored request parameters exclude `securityToken`. This includes no-data acknowledgements and bodies that later fail the chunk.
- FR-7: Silver shall hold typed values, the unit, timezone-aware UTC `period_start_utc` and `resolution`, in one table per dataset.
- FR-8: The system shall compute each interval start from the `Period` start, the `resolution` and the point `position`. For curve type `A03`, an omitted position takes the value of the previous point, up to the end of that `Period` and never beyond it or into another `Period`.
- FR-9: A response may hold several `Period`s and resolutions; each keeps its own resolution (D-9).
- FR-10: A response means "no matching data" only if all three hold: HTTP 200, root element `Acknowledgement_MarketDocument` and reason code 999. It shall not be quarantined and shall not fail its chunk; the chunk counts as having no data (FR-18). Any other acknowledgement fails the chunk. HTTP 400, also with code 999, is a failed request and never "no data" (D-26).
- FR-11: Records that fail validation, and conflicting duplicates (same natural key, different values in one chunk), shall go to quarantine without stopping the run, subject to FR-12. Exact duplicates collapse. A document that cannot be parsed as the expected type fails the chunk and is not quarantined.
- FR-12: If more than 5% of the records read in a chunk are quarantined, the chunk shall fail after bronze and quarantine are written and before the silver `MERGE` and the watermark advance, and the run fails (D-5). A record is one published `Point`, counted before `A03` expansion; forward-filled intervals never count; a `TimeSeries` with an invalid header quarantines all its points (D-21).
- FR-13: Silver shall be written with `MERGE` on the natural key, which includes at least the zone, `period_start_utc`, `resolution` and, for generation, the production type and the direction (generation or consumption). The key is provisional until the recorder evidence fixes it (D-19, OQ-10). **Amended 2026-12-16:** the key is fixed by D-33: for prices it includes `sequence`. An existing row shall be updated only when its value hash changed. Rows keep `first_seen_at`, `last_updated_at` and `revision_count`, none of which takes part in change detection.
- FR-14: One watermark shall be kept per (`source='entsoe'`, `route`=dataset, `respondent`=zone). It means "contiguously covered up to", advances only after the silver `MERGE` of a chunk with data succeeds, never moves beyond the run's `end` minus 1 hour and never moves backwards. A chunk with no data does not advance it (FR-18). A disjoint backfill writes the data, leaves the watermark unchanged and logs a warning with both values.
- FR-15: Each run shall be recorded in `ops.pipeline_runs`, with its status, windows, per-stream counts and an error summary without secrets.
- FR-16: The refactor in D-14 shall not change the behaviour of `gridcarbon ingest eia` or `gridcarbon check-credentials`, nor any existing table schema.
- FR-17: A regular run shall request `A44` up to `end` plus 48 hours. A backfill shall request `A44` only within its effective window (D-16).
- FR-18: A chunk with no data shall not advance the watermark, in a regular run or a backfill. In a regular run, after every chunk has run, each (dataset, zone) with no data over its whole window shall be named in one error and the run shall fail (D-23). Data for only part of the window, with the end missing, is accepted. Intervals at or after `end` (`A44`) do not count as data for either rule (D-17).
- FR-19: A response that does not parse as XML or has an unexpected root element, a `Period` without a usable `timeInterval` or `resolution` (D-25), and any violation of the following shall fail the chunk: for each `Period`, curve `A01` has exactly interval / resolution points, one per position; curve `A03` positions start at 1 and fall inside the declared `timeInterval`, and forward-fill stops at the declared end. Bronze is kept, and nothing reaches quarantine, silver or the watermark. This is deliberately stricter than spec 002, where an invalid JSON envelope fails before bronze (D-22). A body that is not valid UTF-8 fails the chunk without bronze.

## 4. Non-functional requirements

- NFR-1 (throttling): A client-side throttle shall keep request starts, retries included, at most 1 per second. The guarantee holds for one process (D-8).
- NFR-2 (retry): HTTP 429, 500, 502, 503, 504, timeouts and connection errors shall be retried with jittered exponential backoff between 1 and 60 seconds, 5 attempts in total; `Retry-After` is honoured, capped at 60 seconds. No other status is retried. Redirects are not followed. **Amended 2026-12-29** (human; specs/006 D-40): HTTP **599** is retried too, with the same backoff, attempts and `Retry-After` cap. ENTSO-E only.
- NFR-3 (secrets): The token shall not appear in bronze, ingestion metadata, silver, quarantine, ops tables, fixtures, logs or exception messages.
- NFR-4 (logs): Log lines shall be JSON and carry `run_id`, `source`, `window_start` and `window_end` (the effective window). Request URLs shall not be logged.
- NFR-5 (tests): CI shall never call the real ENTSO-E API.
- NFR-6 (timeout): The request timeout shall be at least 30 seconds (`sources.md`, ENTSO-E finding 7).
- NFR-7 (idempotency): Rerunning a window with unchanged responses shall add no commit to silver, quarantine or watermarks. Bronze and `ops.pipeline_runs` do grow.

## 5. Acceptance criteria

- [x] AC-1 (FR-1, D-2): Given recorded responses for the three documents and zones, when a backfill is ingested, then each (dataset, zone) is requested with the document and process types in D-2 and its rows reach the dataset's silver table. — Evidence: e2e `test_backfill_regular_rerun_revision_and_no_data` (`tasks.md`, "AC status").
- [x] AC-2 (FR-2): Given only `--start`, an unaligned bound, or an `--end` one hour after the current hour, when the command runs, then it fails before any request; an `--end` equal to the current hour is accepted. — Evidence: cli `test_bad_arguments_exit_one_before_any_request`, `test_an_end_one_hour_past_the_current_hour_fails_and_the_current_hour_is_accepted` (`tasks.md`, "AC status").
- [x] AC-3 (FR-3): Given a backfill of [00:00, 03:00), when it is planned, then the effective window starts 72 hours earlier and both windows are logged. — Evidence: planner `test_backfill_effective_window_is_padded_72h_before_start` (`tasks.md`, "AC status").
- [x] AC-4 (FR-4): Given `covered_through` per (dataset, zone), when a regular run is planned, then `start` follows FR-4; one missing pair fails it and names the pair. — Evidence: planner `test_regular_start_is_coverage_plus_1h_capped_at_end_minus_72h`, `test_regular_start_uses_the_minimum_coverage_over_datasets_and_zones`, `test_regular_with_one_pair_missing_fails_and_names_that_pair`, `test_regular_with_two_pairs_missing_names_both` (`tasks.md`, "AC status").
- [x] AC-5 (FR-4, D-7): Given a gap of more than 7 days, when a regular run is planned, then it fails before any request and writes no data; a gap of exactly 7 days is accepted. — Evidence: planner `test_regular_gap_of_exactly_7_days_is_accepted`, `test_regular_gap_of_7_days_plus_1h_fails_and_asks_for_a_backfill` (`tasks.md`, "AC status").
- [x] AC-6 (FR-5): Given a failed request in the second chunk, when the run ends, then it failed, the first chunk's data stays and nothing from the second chunk is written. — Evidence: ingest `test_a_failed_second_chunk_keeps_the_first_and_writes_nothing_of_the_second` (`tasks.md`, "AC status").
- [x] AC-7 (FR-6): Given a recorded response, when it is ingested, then the bronze payload encoded as UTF-8 equals the response bytes and the stored parameters hold no `securityToken`. — Evidence: writers `test_bronze_payload_round_trips_the_body_and_params_hold_no_token` (`tasks.md`, "AC status").
- [x] AC-8 (FR-7, FR-9, D-9): Given a window whose response mixes `PT15M` and `PT60M`, when it is ingested, then each row keeps its own resolution and UTC start, no value is aggregated, and two rows with the same start and different resolutions both exist. — Evidence: parser `test_mixed_resolutions_keep_their_own_resolution_and_are_not_aggregated`, `test_one_start_in_two_resolutions_gives_two_rows` (`tasks.md`, "AC status").
- [x] AC-9 (FR-8, FR-19, D-10): Given an `A03` `Period` with omitted positions, including the last ones, when it is ingested, then every interval up to the declared end has one row with the previous point's value, and none lies at or after that end. — Evidence: parser `test_a03_forward_fills_to_the_declared_end_and_never_beyond`, `test_a03_fill_stops_at_the_end_of_each_period` (`tasks.md`, "AC status").
- [x] AC-10 (FR-10, FR-18): Given a no-data acknowledgement in a backfill, when it is ingested, then bronze holds it, nothing reaches quarantine or silver, the run succeeds and the watermark does not advance. — Evidence: ingest `test_a_no_data_chunk_writes_bronze_only_and_a_backfill_notes_the_empty_pair`, `test_a_no_data_chunk_makes_no_write_after_bronze`, `test_a_backfill_with_no_data_anywhere_still_succeeds` (`tasks.md`, "AC status").
- [x] AC-11 (FR-10): Given any other acknowledgement with HTTP 200, when it is ingested, then bronze holds it, the chunk fails and its watermark does not advance; with HTTP 400 the request fails and nothing is written. — Evidence: ingest `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (cases `other-acknowledgement`, `http-400`) (`tasks.md`, "AC status").
- [x] AC-12 (FR-11): Given an invalid record among valid ones, under the 5% limit, then it goes to quarantine and the valid ones reach silver; conflicting duplicates are quarantined, exact duplicates give one row. — Evidence: records `test_exact_duplicates_collapse_to_one_row_and_are_not_quarantined`, `test_conflicting_duplicates_are_withheld_and_each_point_behind_them_is_quarantined_once` (`tasks.md`, "AC status").
- [x] AC-13 (FR-6, FR-19, D-22): Given a UTF-8 body that is cut off, not well-formed XML, or has an unexpected root element, then bronze holds it, the chunk fails and nothing reaches quarantine, silver or the watermark. — Evidence: ingest `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (cases `cut-off-xml`, `wrong-root`, `other-acknowledgement`) (`tasks.md`, "AC status").
- [x] AC-14 (FR-12): Given more than 5% of a chunk's records quarantined, then bronze and quarantine are written, silver and the watermark are not, and the run fails naming the dataset, zone and share; exactly 5% succeeds. — Evidence: ingest `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (case `over-5-percent`: bronze and quarantine written, silver and watermark not), `test_exactly_5_percent_quarantined_succeeds` (`tasks.md`, "AC status").
- [x] AC-15 (FR-13, NFR-7): Given the same window and responses ingested twice, then silver is identical, no commit is added to silver, quarantine or watermarks, and `ops.pipeline_runs` has one row per run. — Evidence: e2e `test_backfill_regular_rerun_revision_and_no_data` (`tasks.md`, "AC status").
- [x] AC-16 (FR-13): Given a revised value, when the window is ingested again, then the key has one row with the new value; `first_seen_at` is unchanged, `revision_count` is 1 higher and `last_updated_at` changed. — Evidence: silver `test_insert_rerun_and_revision` (`tasks.md`, "AC status").
- [x] AC-17 (FR-13): Given a negative day-ahead price, when it is ingested, then it reaches silver unchanged. — Evidence: writers `test_a_negative_price_reaches_silver_unchanged` (`tasks.md`, "AC status").
- [x] AC-18 (FR-14, D-11): Given a successful chunk with data of a (dataset, zone), then the watermark row has `source='entsoe'`, `route`=dataset, `respondent`=zone and `covered_through`= the earlier of chunk end and run `end`, minus 1 hour, also for sub-hourly data; EIA rows are unchanged. — Evidence: ingest `test_a_backfill_of_the_recorded_day_is_ingested` (source, route, respondent), `test_two_chunks_advance_the_watermark_contiguously` (`tasks.md`, "AC status").
- [x] AC-19 (FR-14): Given a watermark, when an older chunk, a disjoint backfill or a concurrent `MERGE` arrives, then it never moves backwards, and a disjoint chunk logs both values. — Evidence: wm `test_an_older_or_repeated_chunk_never_regresses_and_writes_nothing`, `test_a_disjoint_backfill_warns_with_both_values_and_does_not_advance`, `test_a_concurrent_newer_value_forces_a_reread_and_is_kept` (`tasks.md`, "AC status").
- [x] AC-20 (FR-15): Given a successful and a failed run, then each has one `ops.pipeline_runs` row with its status and no secret. — Evidence: e2e `test_backfill_regular_rerun_revision_and_no_data` (seven runs, one failed, one `pipeline_runs` row each) (`tasks.md`, "AC status").
- [x] AC-21 (NFR-1): Given a burst of requests and retries, then request starts are at least 1 second apart (fake clock). — Evidence: client `test_a_burst_of_requests_starts_at_most_once_per_second`, `test_retries_are_throttled_too`, `test_the_throttle_waits_only_for_the_rest_of_the_second` (`tasks.md`, "AC status").
- [x] AC-22 (NFR-2): Given a retryable status, a timeout or a connection error followed by 200, then the request succeeds; given 400 or 401 or a redirect, it fails without a retry and without following it. — Evidence: client `test_429_then_200_succeeds`, `test_a_server_error_then_200_succeeds`, `test_a_timeout_or_connection_error_then_200_succeeds`, `test_http_401_fails_without_a_retry`, `test_any_other_status_fails_without_a_retry`, `test_the_request_has_a_timeout_and_follows_no_redirect` (`tasks.md`, "AC status").
- [x] AC-23 (D-12, NFR-3): Given a fake token, when a run succeeds or fails, including a transport error that quotes the URL, then the token is absent from bronze, all other tables, logs and error messages. — Evidence: e2e `assert_no_token` over bronze, silver, quarantine, `pipeline_runs`, watermarks and output of seven runs, one failed (`tasks.md`, "AC status").
- [x] AC-24 (D-12): Given a response holding the token raw, URL-encoded or base64, then the run aborts and nothing from that chunk is written. — Evidence: e2e `test_a_response_echoing_the_token_aborts_the_chunk_and_writes_nothing` (raw, URL-encoded, base64) (`tasks.md`, "AC status").
- [x] AC-25 (D-12, D-15): Given a response holding a fake token in any of those forms, when the recorder processes it, then it fails and writes nothing. — Evidence: `test_record_entsoe_fixtures.py::test_echoed_token_fails_and_writes_nothing`, `test_token_in_a_response_header_fails_and_writes_nothing`, `test_token_in_the_metadata_to_be_saved_is_refused` (`tasks.md`, "AC status").
- [x] AC-26 (D-14, FR-16): Given the refactor, when the unit and integration suites run, then all spec 002 tests pass with no change other than import paths, and the D-41 note in spec 002 is corrected. — Evidence: Spec 002 unit and integration suites pass with import-only changes (T1a [498df40], T1b [e345a43], T1c [28d7a2b]) (`tasks.md`, "AC status").
- [x] AC-27 (D-15): Given the recorder fixtures, then each open question answered by them is recorded in `docs/sources.md` before the parser task starts (manual check). — Evidence: Done 2026-12-16: `docs/sources.md`, "ENTSO-E recorder run" (OQ-1 to OQ-4, OQ-6, OQ-7, OQ-10) (`tasks.md`, "AC status").
- [x] AC-28 (D-15): Given a real regular run and its rerun, then rows, rerun counts, watermarks, publication lag and a token search over logs and bronze are recorded in `docs/sources.md` before the CLI task is merged (manual check).
- [x] AC-29 (FR-17, FR-14, D-16): Given a regular run, when `A44` is requested, then the requests reach `end` plus 48 hours, the returned future intervals reach silver and `covered_through` is `end` minus 1 hour. — Evidence: ingest `test_a_regular_run_reaches_48_hours_past_end_but_covers_only_up_to_end` (`tasks.md`, "AC status").
- [x] AC-30 (FR-17, D-16): Given a backfill, then no `A44` request goes past its window. — Evidence: planner `test_backfill_day_ahead_never_goes_past_the_effective_window` (`tasks.md`, "AC status").
- [x] AC-31 (FR-18, D-17): Given a chunk with no data, in a regular run or a backfill, then its watermark is unchanged, or still absent; a later chunk of the same run that is disjoint from the watermark does not advance it. — Evidence: ingest `test_a_no_data_chunk_leaves_a_later_disjoint_chunk_from_moving_the_watermark` (`tasks.md`, "AC status").
- [x] AC-32 (FR-18, D-17, D-23): Given a regular run in which two (dataset, zone) pairs have no data before `end` over their whole window, also when `A44` has intervals after `end`, then every other chunk is committed, the run then fails with one error naming both pairs, and their watermarks are unchanged. — Evidence: ingest `test_a_regular_run_with_empty_pairs_fails_at_the_end_naming_each`, `test_day_ahead_rows_at_or_after_end_are_stored_but_are_not_data`, `test_a_chunk_that_spans_end_with_rows_only_after_it_does_not_advance_the_watermark` (`tasks.md`, "AC status").
- [x] AC-33 (FR-18, D-17): Given a regular run in which the last hours of the window are missing but earlier ones have data, then the run succeeds and the watermark advances to `end` minus 1 hour. — Evidence: ingest `test_a_regular_run_whose_last_hours_are_missing_succeeds` (`tasks.md`, "AC status").
- [x] AC-34 (FR-19, D-18): Given an `A01` `Period` with fewer or more points than interval / resolution, or with a repeated position, then the chunk fails, bronze holds the response, and quarantine, silver and the watermark are unchanged. — Evidence: ingest `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (case `a01-missing-point`) (`tasks.md`, "AC status").
- [x] AC-35 (FR-19, D-18): Given an `A03` `Period` with no position 1, or a position outside its `timeInterval`, then the chunk fails in the same way. — Evidence: ingest `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (case `a03-without-position-1`) (`tasks.md`, "AC status").
- [x] AC-36 (FR-12, D-21): Given an `A03` response whose expansion would put the quarantine share on the other side of 5%, then the share is computed on published points only; a `TimeSeries` with an invalid header adds all its points to quarantine and to the share. — Evidence: records `test_the_share_is_computed_on_published_points_not_intervals`, `test_an_invalid_header_adds_all_its_points_to_the_share` (`tasks.md`, "AC status").
- [x] AC-37 (FR-5, D-23): Given a technical failure in one chunk, then no later chunk runs and no no-data check replaces its error. — Evidence: ingest `test_a_technical_failure_is_not_replaced_by_the_no_data_check`, `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (one request only) (`tasks.md`, "AC status").
- [x] AC-38 (FR-19, D-22): Given a body that is not valid UTF-8, then the chunk fails and nothing from it is written, bronze included. — Evidence: ingest `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (case `not-utf8`: no bronze) (`tasks.md`, "AC status").
- [x] AC-39 (FR-19, D-25): Given a `Period` without a usable `timeInterval` or `resolution`, then bronze holds the response and the chunk fails. — Evidence: ingest `test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps` (case `period-without-resolution`: bronze kept) (`tasks.md`, "AC status").
- [x] AC-40 (FR-10, D-26): Given the same acknowledgement body with code 999, when it arrives with HTTP 200, then the chunk has no data and the run goes on; when it arrives with HTTP 400, then the run fails as a failed request, nothing is written and no watermark changes. **Amended 2026-12-16:** HTTP 400 with code 999 was not observed (D-30); this half is proven on a hand-written body, and the rule stays defensive. — Evidence: client `test_http_400_with_code_999_is_a_failed_request` (`tasks.md`, "AC status").

## 6. Open questions

Each is answered by the recorder (R), a spike (S), documentation read by the human (H) or a human decision (D), not by assumption. "Proposed" items are not applied.

### OQ-1: EIC codes and domains (R, H)

Decided -> D-28 (2026-12-16).

Which EIC code identifies DE-LU, FR and ES, and which domain parameter and area type (bidding zone or control area) does each document accept? A wrong code may return "no matching data" rather than an error, so every (document, zone) must return real data in the recorder run.

### OQ-2: actual resolutions (R)

Decided -> D-29 (2026-12-16).

Which resolutions does each document use per zone in a recent window? Is day-ahead `A44` now 15-minute? Which curve types appear? A curve type other than `A01` or `A03` has no rule yet.

### OQ-3: no-data acknowledgement (R, H)
Decided -> D-30 (2026-12-16).

What are the status, root element and reason code and text when there is no data, and how is it told apart from a real failure? `sources.md`, ENTSO-E finding 5, says reason 999 is used both for no data (HTTP 200) and for invalid parameters (HTTP 400).

### OQ-4: token echo (R)
Decided -> D-31 (2026-12-16).

Does any response, including acknowledgements and error pages, echo `securityToken`?

### OQ-5: no data and coverage (D)

Decided -> D-17 (2026-12-10).

### OQ-6: limits and chunk size (H, S)
Decided -> D-26 (2026-12-10). Paging, compression and response size observed -> D-34 (2026-12-16); completeness is checked per `Period` (D-18).

### OQ-7: DST and period boundaries (R)
Decided -> D-32 (2026-12-16); the proposal below is adopted.

Is every timestamp in the response UTC, including across a DST change? Is a response clipped to the requested period, or does it cover whole days (`sources.md`, ENTSO-E finding 5)? If it covers more:
- Proposed: silver keeps every returned interval; coverage follows the requested chunk only.

### OQ-8: revisions and publication lag (R, S)
Does ENTSO-E revise published values, how fast, and what is the publication lag per document? Is a `revisionNumber` meaningful? This also informs 002 OQ-20.

### OQ-9: what is a record? (D)

Decided -> D-21 (2026-12-10).

### OQ-10: natural key per dataset (R, D)
Decided -> D-33 (2026-12-16).


Which fields identify a series besides zone, start, resolution and production type? To check: whether `A75` has separate series for generation and consumption of one production type (in-domain and out-domain), which would collide without a direction column; and whether `A44` has several series for one interval (auction or sequence, contract type, currency).

- Plan (D-19): the design proposes the key, with a direction column for `A75`; the recorder evidence fixes it; the parser task depends on it.

### OQ-11: day-ahead prices lie in the future (D)

Decided -> D-16 (2026-12-10).

### OQ-12: XML parser (D)
- Proposed: the standard library `xml.etree.ElementTree`, already used by the credentials check; no new dependency. Any other parser needs approval.

### OQ-13: terms of use (H)
What attribution do the current terms require, and may all three datasets be re-used and published (`sources.md`, ENTSO-E finding 6)?

Decided for the fixtures -> D-27 (2026-12-15): raw responses stay out of the repository and the committed fixtures hold synthetic values. The question itself stays open for anything published (the public dashboard).

### OQ-14: invalid `Period` header (D)
Decided -> D-25 (2026-12-10).

### Blocks implementation

- Before `design.md`: none.
- Before the parser: OQ-1 to OQ-4, OQ-7 and OQ-10 (recorder run, D-15): all answered 2026-12-16 (D-28 to D-33).
- Not blocking: OQ-8 and OQ-13 (OQ-13 before anything is published). OQ-12 is decided in `design.md`.
- The D-14 refactor is blocked by none.
