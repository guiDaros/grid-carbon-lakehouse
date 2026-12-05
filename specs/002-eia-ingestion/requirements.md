# 002 — EIA ingestion: Requirements

## 1. Goal and scope

Ingest hourly US grid data from the EIA API v2 into bronze and silver, so that later specs can compare when and where electricity is cleanest. Re-running any window must give the same result.

**In scope**
- Routes `region-data`, `fuel-type-data` and `interchange-data`, with `frequency=hourly`.
- Respondents CISO and ERCO, confirmed in the EIA respondent facet list on 2026-12-04.
- Bronze (raw payloads), silver (typed, merged), quarantine and watermarks.
- Backfill of any window with `--start` / `--end`.

**Out of scope**
- `frequency=local-hourly` and the `retail-sales` route.
- Other respondents, ENTSO-E, Open-Meteo, gold models and scheduling.

## 2. Decisions

"Basis" is the evidence behind each decision; `sources.md` is `docs/sources.md`.

| # | Topic | Decision | Basis |
|---|---|---|---|
| D-1 | Respondents | Two respondents, CISO and ERCO, confirmed in the EIA respondent facet list on 2026-12-04. | Codes confirmed in the respondent facet list, observed 2026-12-04. |
| D-2 | Frequency | `hourly` only; `local-hourly` is out of scope | `local-hourly` returned HTTP 500 once, observed 2026-12-04 (`sources.md`, EIA finding 10) |
| D-3 | Routes | `region-data`, `fuel-type-data`, `interchange-data`; `retail-sales` is out of scope | All three returned HTTP 200, observed 2026-12-04 (`docs/spikes/001-findings.md`) |
| D-4 | Forecasts | Forecast rows (`DF`, future periods) share the table with realised rows; a flag column tells them apart | `DF` has future timestamps (`sources.md`, EIA finding 2) |
| D-5 | Window | Ours is `[start, end)`; send EIA `end` = window end minus 1 hour | EIA returns the `end` period inclusive, observed 2026-12-04 (`sources.md`, EIA `start` / `end`) |
| D-6 | Retry | `tenacity` with backoff for HTTP 429, 500 and 503; dependency added in the code task, not in this spec | Decision, 2026-12-04 |
| D-7 | Rate limit | Client-side throttle, well under about 9,000 requests per hour and 5 per second | EIA FAQ (`sources.md`, EIA finding 3) |
| D-8 | Sorting | The ingestion sorts explicitly | Response is newest first, observed 2026-12-04 (`sources.md`, EIA finding 11) |
| D-9 | Pagination | `length` up to 5,000 rows; advance `offset` until `total` is reached | EIA documentation (`sources.md`, EIA finding 1) |
| D-10 | Watermarks | Per series identity of each route: (respondent, type) for region-data; (respondent, fueltype) for fuel-type-data; (fromba, toba) for interchange-data. | `sources.md`, EIA finding 2 |
| D-11 | Reprocessing | Re-pull the last 72 hours; merge on the route's natural key: (respondent, type, period) for region-data; (respondent, fueltype, period) for fuel-type-data; (fromba, toba, period) for interchange-data; plus a value hash. | ADR-0005 |
| D-12 | Secrets | `api_key` is never written to bronze; each route is checked before raw payloads are stored | Key not observed in 10 responses on 2026-12-04 (`sources.md`, EIA finding 7) |
| D-13 | Tests | Fixtures recorded once with the key removed; `respx` tests, as in the credentials check | Decision, 2026-12-04 |
| D-14 | Validation | `pydantic` v2 for the EIA response envelope and rows. Already a dependency in `pyproject.toml` (`pydantic>=2.14.4`); no new dependency. | Decision, 2026-12-04 |
| D-15 | Logging | `structlog` with JSON output, as already used in the project | Decision, 2026-12-04 |
| D-16 | Series types (OQ-5) | `region-data` ingests types `D`, `DF` and `NG`. `TI` stays out of scope. | 2026-12-04 |
| D-17 | Reprocessing window (OQ-9) | A regular run re-pulls the last 72 hours counted back from the run time. A backfill also re-pulls the 72 hours before its own window. | 2026-12-04 |
| D-18 | Forecast horizon (OQ-10) | A regular run requests `DF` for the 72 hours after the run time. | 2026-12-04 |
| D-19 | Value hash (OQ-2) | The value hash is only a change detector; it is not part of the match key. | 2026-12-04 |
| D-20 | Watermark definition (OQ-3) | docs/design-doc.md section 4 defines watermarks per series identity (see D-10). | 2026-12-04 |
| D-21 | Past forecasts (OQ-6) | A `DF` row stays `DF` after its period passes; the realised value arrives in a separate `D` row for the same period. | 2026-12-04 |
| D-22 | Silver tables (OQ-7) | One silver table per route. | 2026-12-04 |
| D-23 | Window alignment (OQ-11) | A window that is not aligned to the hour is rejected. | 2026-12-04 |
| D-24 | Sort order (OQ-13) | Sort explicitly by `period` ascending, with the facet columns as tie-breakers. | 2026-12-04 |
| D-25 | Throttle and retry limits (OQ-14) | 1 request per second, 5 attempts, maximum backoff 60 seconds. | 2026-12-04 |
| D-26 | Retryable errors (OQ-15) | Retry timeouts and connection errors as well; do not retry 4xx codes other than 429. | 2026-12-04 |
| D-27 | Echoed key (OQ-16) | A route that echoes the key fails the run; nothing is written. | 2026-12-04 |
| D-28 | Period convention (OQ-8) | The API period marks the end of the hour, as in the EIA-930 published files. | docs/spikes/002-period-convention.md, test on 2026-12-04 (8 of 8 hours matched). |

## 3. Functional requirements

- FR-1: The system shall ingest the three routes in D-3 for the configured respondents, through the `gridcarbon` CLI.
- FR-2: The command shall accept `--start` / `--end` in UTC as `[start, end)` and send EIA an `end` one hour before the window end.
- FR-3: Every data request shall send `frequency=hourly` and an explicit sort.
- FR-4: The system shall request pages of at most 5,000 rows until `total` is reached. If fewer rows than `total` are collected, the run shall fail.
- FR-5: Bronze shall store each payload exactly as received, append-only, with the ingestion metadata listed in ADR-0005.
- FR-6: Silver shall hold typed values (EIA returns them as strings) and timezone-aware UTC periods.
- FR-7: Records that fail validation shall go to quarantine without stopping the run.
- FR-8: Silver shall be written with `MERGE` on the natural key. An existing row shall be updated only when its value hash changed.
- FR-9: Forecast and realised rows shall share one table, and a flag column shall tell them apart.
- FR-10: Each regular run shall also re-pull the last 72 hours.
- FR-11: Watermarks shall be kept per series identity of each route (see D-10). A forecast shall not advance the watermark of a realised series, and no watermark shall move backwards.

## 4. Non-functional requirements

- NFR-1 (throttling): A client-side throttle shall keep all EIA requests, including retries, under both limits in D-7.
- NFR-2 (retry): HTTP 429, 500 and 503 shall be retried with backoff, up to a fixed number of attempts. HTTP 400 shall not be retried.
- NFR-3 (secrets): The API key shall not appear in bronze, ingestion metadata, fixtures, logs or exception messages.
- NFR-4 (logs): Log lines shall be JSON and carry `run_id`, `source`, `window_start` and `window_end`. Request URLs shall not be logged.
- NFR-5 (tests): CI shall never call the real EIA API.

## 5. Acceptance criteria

- [ ] AC-1: Given the EIA respondent facet list, when the configured codes are compared with it, then every code is present (manual check).
  Checked on 2026-12-04: CISO and ERCO are in the respondent facet list (83 codes).
- [ ] AC-2: Given the window [00:00, 03:00) run as a backfill, when it is ingested, then the request end is hour 02, periods 00, 01 and 02 are stored, and re-pulled rows from the 72 hours before 00:00 leave silver unchanged when their values have not changed.
- [ ] AC-3: Given a fixture for each route, when its boundary periods are checked, then the inclusive `end` in D-5 is confirmed for that route.
- [ ] AC-4: Given a response whose `total` exceeds one page, when it is ingested, then every row is stored once; if a page is missing, the run fails.
- [ ] AC-5: Given the same window and the same responses, when it is ingested twice, then the silver contents are identical.
- [ ] AC-6: Given a revised value inside the last 72 hours, when the next run ends, then silver has one row for that key, with the new value.
- [ ] AC-7: Given realised and `DF` rows, when they are ingested, then the flag tells them apart and the `DF` rows leave the realised watermark unchanged.
- [ ] AC-8: Given HTTP 429, 500 or 503 followed by 200, when a request is made, then it succeeds after backoff; given HTTP 400, it fails without a retry.
- [ ] AC-9: Given a burst of requests, when the throttle is active, then the measured rate stays under the configured limit.
- [ ] AC-10: Given a fake API key, when a run succeeds or fails, then the key is absent from bronze, logs and exception messages.
- [ ] AC-11: Given one real response per route, when it is searched for the API key, then the result is recorded in `docs/sources.md` before that route writes to bronze (manual check).
- [ ] AC-12: Given an invalid record among valid ones, when they are ingested, then it goes to quarantine and the valid ones reach silver.

## 6. Open questions

Decided items are recorded in section 2 with their D number. OQ-12 stays open; fixtures answer it during implementation.

### OQ-1: decided (D-10, D-11); facet names verified 2026-12-04

Does the key (respondent, type, period) fit `fuel-type-data` and `interchange-data`? Their facets were verified on 2026-12-04 (see D-10 and D-11), and a key that is too narrow would merge distinct rows.

- Proposed: the natural key includes every facet dimension of each route. Verify the facet names from the route metadata before finalising; do not guess them. This would amend D-11.

### OQ-2: decided (D-19)

Is the value hash only a change detector? FR-8 assumes so, as in ADR-0005. If it were part of the match key, each revision would add a duplicate row.

- Proposed: the value hash is only a change detector; it is not part of the match key.

### OQ-3: decided (D-20)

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

### OQ-8: decided (D-28)

Does `period` mark the start or the end of the hour? (`sources.md`, EIA finding 6)

- Found: "Hourly data are published using the hour ending time reporting convention." ([About the EIA-930 data](https://www.eia.gov/electricity/930-content/about.html), "Time reporting", read 2026-12-04). The quote is about published data; whether the API `period` follows it is not confirmed.

### OQ-9: decided (D-17)

Are the 72 hours counted back from the run time, the window end or the watermark? Do explicit backfills also re-pull them?

### OQ-10: decided (D-18)

How far into the future should a regular run request `DF`?

### OQ-11: decided (D-23)

Should a window that is not aligned to the hour be rejected or rounded?

- Proposed: reject it.

### OQ-12: open: answered by fixtures during implementation; does not block the start of implementation

Do `fuel-type-data` and `interchange-data` paginate and treat `end` like `region-data`? To be answered by fixtures during implementation.

### OQ-13: decided (D-24)

Which sort keeps the row order stable across pages, when many rows share a `period`?

- Proposed: sort explicitly by `period` ascending, with the facet columns as tie-breakers.

### OQ-14: decided (D-25)

What throttle rate, number of attempts and maximum backoff should be used?

- Proposed: 1 request per second, 5 attempts, maximum backoff 60 seconds. 1 per second is 3,600 per hour, 40% of the limit in D-7.

### OQ-15: decided (D-26)

Should timeouts and connection errors be retried too? D-6 covers only HTTP statuses.

- Proposed: retry timeouts and connection errors as well; do not retry 4xx codes other than 429.

### OQ-16: decided (D-27)

If a route does echo `api_key`, should its payload be redacted or rejected?

- Decided: a route that echoes the key fails the run; nothing is written.

### Blocks implementation

None. All blocking questions are decided.
