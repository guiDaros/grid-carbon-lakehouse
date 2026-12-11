# 002 — EIA ingestion: Design

## Overview

`gridcarbon ingest eia` plans a window, splits it into chunks of at most 7 days, and for each
chunk fetches every page, checks it, then writes bronze, quarantine, silver and watermarks, in
that order (requirements D-29 to D-31). All Delta writes go through delta-rs (ADR-0009), all
paths through `storage.table_uri` (`src/gridcarbon/storage.py`, lines 71–92). `D-n`, `FR-n` and
`AC-n` below refer to `requirements.md` of this spec, except D-40 onwards, which are defined
in "Decisions added during implementation" below.

Terms: a **window** is `[start, end)` in physical hours, each hour named by its start. A
**label** is the raw EIA `period`, which names the end of the hour (D-28):
`period_start_utc = label - 1h`. A **stream** is one kind of request: `region-data` realised
(`D`, `NG`), `region-data` forecast (`DF`), `fuel-type-data`, `interchange-data`. All but the forecast
stream are **realised** streams.

What is **not verified** about EIA (everything else cites a source):

| Item | State |
|---|---|
| `start` inclusive | Verified 2026-12-08 on all three routes, one window (`docs/sources.md`, "Recorder run (spec 002, T4)"). |
| `end` inclusive | Verified 2026-12-08 on all three routes, one window (`docs/sources.md`, "Recorder run (spec 002, T4)"). |
| Hour-ending label | Tested for `region-data`, CISO, `D`, 8 hours (`docs/spikes/002-period-convention.md`, lines 42–54). Other types and routes: not verified. |
| Facet names `fueltype`, `fromba`, `toba` | Verified 2026-12-08 as row fields and sort columns (`docs/sources.md`, "Recorder run (spec 002, T4)"). |
| Respondent codes usable as `fromba` values | Verified 2026-12-08 for CISO and ERCO: the filter returned only matching rows (`docs/sources.md`, "Recorder run (spec 002, T4)"). |
| `fromba` is the reporting BA; positive value = export | Not verified. |
| Envelope fields `response.total`, `response.data` | Verified 2026-12-08: `total` is a string, rows are in `data` (`docs/sources.md`, "Recorder run (spec 002, T4)"). |
| Row fields | `period` and `value` as strings and `value-units`: Verified 2026-12-08 on all three routes (`docs/sources.md`, "Recorder run (spec 002, T4)"). |
| Sort parameter syntax; `facets[fueltype][]`, `facets[fromba][]` syntax | Sort and `facets[fromba][]`: Verified 2026-12-08 (`docs/sources.md`, "Recorder run (spec 002, T4)"). `facets[fueltype][]`: not verified (never sent). |
| Pagination on `fuel-type-data`, `interchange-data` | Verified 2026-12-08 with `offset` / `length`, one window (OQ-12) (`docs/sources.md`, "Recorder run (spec 002, T4)"). |
| `Retry-After` sent by EIA, and its format | Not verified. |

## Components & files

| Path | Responsibility |
|---|---|
| `src/gridcarbon/sources/eia/config.py` | Typed `Final` constants (below). Not environment settings. |
| `src/gridcarbon/sources/eia/planner.py` | Pure window planner: no I/O, `now` and watermarks passed in. The watermark-advance rule and the window checks live in `src/gridcarbon/coverage.py` (spec 003 T1a). |
| `src/gridcarbon/sources/eia/requests.py` | Pure: request parameters per stream and chunk, without the key. Shared by client and recorder. |
| `src/gridcarbon/sources/eia/client.py` | HTTP: pagination over the shared core. Throttle, retry, status and echo checks live in `src/gridcarbon/sources/transport.py` (spec 003 T1b). |
| `src/gridcarbon/sources/eia/models.py` | Pydantic v2 envelope and one row model per route. |
| `src/gridcarbon/sources/eia/parser.py` | Pure: bronze payload bytes → valid rows, quarantine records. |
| `src/gridcarbon/hashing.py` | Value and record hashes (spec 003 T1c; was `sources/eia/tables.py`). |
| `src/gridcarbon/sources/eia/writers.py` | Bronze append, silver `MERGE`, quarantine paths. The quarantine record, `MERGE` and D-51 guard live in `src/gridcarbon/quarantine.py`, the Arrow builders in `src/gridcarbon/arrow.py` (spec 003 T1c). |
| `src/gridcarbon/sources/eia/ingest.py` | Orchestrates one run: plan, chunks, write order, counts. |
| `src/gridcarbon/echo.py` | `contains_secret(content: bytes, secret: SecretStr) -> bool`, shared by client and recorder. |
| `src/gridcarbon/delta_io.py` | Create-if-missing, append, `MERGE`, commit-conflict retry, reads. |
| `src/gridcarbon/ops.py` | `watermarks` and `pipeline_runs` schemas and writers. |
| `src/gridcarbon/storage.py` | Change: `create_table` gains an optional `partition_by`; today it has none (lines 184–197). Paths and protocol pinning are unchanged. |
| `src/gridcarbon/cli.py` | `ingest eia` command; `run_id` and settings in `ctx.obj`. |
| `pyproject.toml`, `uv.lock` | `tenacity`, `arro3-core>=0.9.1` (D-34). |
| `tests/tools/record_eia_fixtures.py` | Fixture recorder (D-35). Under `tests/` so that `mypy` covers it (`pyproject.toml`, line 64); not collected by pytest. |
| `tests/fixtures/eia/` | Recorded bodies and request parameters. |
| `.pre-commit-config.yaml` | Change: exclude `tests/fixtures/eia/` from `trailing-whitespace` and `end-of-file-fixer` **only** (lines 11–12), which would alter recorded bytes. `gitleaks` (lines 43–46) still runs on fixture files, as does every other hook that applies to them. |
| `.gitattributes` | New: `tests/fixtures/eia/** -text`, so that git does not convert line endings in recorded bytes. |

**Constants** (`sources/eia/config.py`)

| Constant | Value | Source |
|---|---|---|
| Respondents | `CISO`, `ERCO` | D-1 |
| Routes and facets | `region-data` (`respondent`, `type`), `fuel-type-data` (`respondent`, `fueltype`), `interchange-data` (`fromba`, `toba`) | D-3, D-10 |
| Realised / forecast types | `D`, `NG` / `DF` | D-16 |
| Page length | 5000 | D-9 |
| Maximum pages per chunk | 50 (design choice, D-48) | — |
| Minimum interval between request starts | 1 s | D-25 |
| Attempts; backoff | 5; 1 to 60 s with jitter; `Retry-After` cap 60 s | D-6 |
| Request timeout | 30 s (design choice; same value as `credentials.py`, line 29) | — |
| Reprocessing window; forecast horizon | 72 h; 72 h | D-17, D-18 |
| Chunk; maximum gap | 7 days; 7 days | D-31, D-29 |
| Ops commit-conflict attempts | 5 (design choice) | — |

Since spec 003 T1, the attempts, backoff, `Retry-After` cap and request timeout are constants of `sources/transport.py`, the ops commit-conflict attempts of `ops.py` (`OPS_COMMIT_ATTEMPTS`), and `QUARANTINE_MAX_SHARE` of `quarantine.py`; the values are unchanged.

**Window planner**

`plan(requested: TimeWindow | None, now: datetime, watermarks) -> Plan`, where `Plan` holds the
mode, requested window (or `None`), effective window and the chunks of each stream.

- Backfill: `--start` / `--end` parsed by `windows.parse_window` (`windows.py`, lines 66–72).
  An `end` later than `floor_hour(now)` is rejected before any request, with an error naming
  `--end` and the latest accepted value (D-39); an equal `end` is accepted.
  Bounds with minutes, seconds or microseconds are rejected (D-23). The check lives in the
  planner; the docstring of `windows.py` says so. Effective window: `[start - 72h, end)`.
- Regular (D-29, D-37, D-38): `end = floor_hour(now)`. The input is `covered_through` per
  (route, respondent). If any configured pair has none, fail ("run a backfill").
  `base = min(covered_through)`. If `end - (base + 1h) > 7 days`, fail; exactly 7 days is
  allowed. `start = min(base + 1h, end - 72h)`.
- Coverage advance (D-38), pure:
  `advance(chunk_start, chunk_end, current) -> new value, unchanged or disjoint`. With
  `candidate = chunk_end - 1h`: if there is no `current`, take `candidate`; if
  `chunk_start > current + 1h`, keep `current` and report disjoint; otherwise take
  `max(current, candidate)`. Bounds are the chunk's, in physical hours. No data values are
  involved. A backfill never has a
  future bound (D-39).
- Realised streams cover the effective window. The forecast stream covers
  `[effective start, end + 72h)` in a regular run and the effective window in a backfill.
- Chunks are contiguous half-open slices of at most 168 hours, oldest first.
- Request labels of a chunk `[a, b)`: `start = a + 1h`, `end = b`, formatted `YYYY-MM-DDTHH`.
  Adjacent chunks share no label if both bounds are inclusive.

**HTTP client**

- One `httpx.Client`; `frequency=hourly`, `data[0]=value`, facets, sort by `period` ascending then
  the facet columns (D-24), `offset`, `length`. `api_key` is added only at send time, so the
  parameter object that is stored or logged never holds it.
- Throttle: waits until 1 s after the previous request start. It runs inside the retried
  function, so retries are throttled too (NFR-1). Clock and sleep are injected. Per process.
- Retry (`tenacity`): statuses 429, 500, 502, 503, 504, `httpx.TimeoutException` and
  `httpx.NetworkError`; nothing else. A numeric `Retry-After` replaces the computed wait, capped
  at 60 s; any other form is ignored.
  Amended 2026-12-08 (D-45): `httpx.RemoteProtocolError` is retried too.
- Errors follow `credentials.py` (module docstring, lines 1–10; `check_source`, lines 166–189):
  no `raise_for_status()`, no httpx exception text, no response body. `EiaError` holds fixed
  text, route, status code and exception class name, and is raised `from None`.
  `credentials.status_failure` (lines 151–163) supplies the status reason.
- Echo check on the bytes of **every** response, whatever its status, before anything else
  (D-12). Needles: the key raw; percent-encoded; and, in the standard and URL-safe
  alphabets, three base64 alignments: encode the key prefixed with `n` = 0, 1 or 2 filler
  bytes and keep only the characters fully determined by the key (from `ceil(8n/6)` up to
  `floor(8(n+len)/6)`). This finds the key inside a longer encoded text. Not covered: base64
  broken by line breaks, and other encodings. A hit raises `KeyEchoError`, with no body in
  the message.
- Body: decoded as strict UTF-8, parsed as JSON, validated as an envelope.
- Pagination: `offset` advances by the rows received until `total` is reached. The chunk fails if
  `total` differs between pages, a page is empty before `total`, or the collected count differs
  from `total` (more or fewer). `total = 0` is a valid empty chunk.

**delta_io**

- `create_if_missing(uri, schema, settings, partition_by=None) -> DeltaTable`: if
  `DeltaTable.is_deltatable` is false, call `storage.create_table`; otherwise open, and fail
  unless the protocol is exactly reader 1 / writer 2 without features (`storage.py`, lines 60–68;
  findings lines 572–573) and the schema and partition columns equal the expected ones.
- `append` and `merge`: before writing, compare the source Arrow schema with the table schema and
  fail on any difference, because delta-rs casts silently (findings lines 297–315).
- `merge(...)`: match predicate on the key; an optional update clause with a change predicate;
  insert when not matched. Every `IS DISTINCT FROM` is in its own parentheses (findings lines
  317–330). Change predicates cover business columns only, never run metadata (findings lines
  360–362).
- `retry_on_conflict(fn)`: on `CommitFailedError`, reopen the table and redo the whole `MERGE`
  (findings lines 266–273).
- Reads: ingestion may read **ops** tables with delta-rs (ADR-0009 is about a single writer).
  It uses `QueryBuilder` with timestamps cast to `Int64`, the pattern of
  `tests/integration/spike_support.py`, lines 119–131. Tested in T3b:
  `test_read_rows_returns_utc_datetimes_dates_and_nulls` (`tests/unit/test_delta_io_merge.py`),
  `test_read_rows_returns_utc_datetimes_and_dates` (`tests/integration/test_delta_io.py`). No timestamp is ever converted by `to_pylist()`: it
  needs `tzdata` on Windows (findings lines 559–568).
- Storage options come from `storage.delta_storage_options` (`storage.py`, lines 95–116).
- Tested in T3a and T3b (listed as not verified before them):
  - `is_deltatable`, through `create_if_missing`:
    `test_create_if_missing_twice_adds_no_commit` (`tests/unit/test_delta_io.py`),
    `test_create_if_missing_twice_creates_once_with_the_pinned_protocol`
    (`tests/integration/test_delta_io.py`).
  - Partitioned tables, create and append:
    `test_create_if_missing_creates_the_table_with_pinned_protocol_schema_and_partitions`,
    `test_append_writes_all_rows_in_one_commit_under_the_partition`
    (`tests/unit/test_delta_io.py`),
    `test_partitioned_append_round_trips_and_keeps_the_protocol`
    (`tests/integration/test_delta_io.py`).
  - Insert-only `MERGE`: `test_insert_only_rerun_inserts_nothing_and_adds_no_commit`
    (`tests/unit/test_delta_io_merge.py`), `test_insert_only_merge_rerun_inserts_nothing`
    (`tests/integration/test_delta_io.py`).
  - Update with an expression such as `target.revision_count + 1`:
    `test_changed_value_updates_only_that_row_with_expressions`
    (`tests/unit/test_delta_io_merge.py`), `test_merge_upserts_once_and_a_rerun_adds_no_commit`
    (`tests/integration/test_delta_io.py`).
  - Added 2026-12-07: `MERGE` into a partitioned table is not verified. T8 verifies it if silver
    is partitioned. Silver is unpartitioned, so it stays not verified and no table needs it.

**Logging, CLI and run id**

- `cli.py` today stores only `Settings` in `ctx.obj` and does not keep the `run_id`
  (lines 32–49). Change: `ctx.obj = AppState(settings, run_id)`; `_settings` reads
  `state.settings`.
- The command opens `logging.run_context(run_id=..., source="eia", window_start, window_end)`
  (`logging.py`, lines 193–215) with the effective window once planned; a backfill also binds
  `requested_start` and `requested_end`.
- `ingest eia [--start] [--end]`: both or neither. It uses `require_storage_uri()` and
  `require_eia_api_key()` (`config.py`, lines 111–117). Exit code 0 on success, 1 otherwise.
- The command catches every exception, as `credentials.py` lines 181–185 does, so that no Typer
  traceback bypasses redaction. It logs fixed text and class names, without `exc_info`.

## Data contracts

### Pydantic input

- Envelope: `response` object with `total` (non-negative integer, numeric string accepted) and
  `data` (list of objects); no top-level `error`. Unknown fields are ignored.
- Rows: `period` (`YYYY-MM-DDTHH`), the route's facet fields (non-empty strings), `value`
  (numeric string or null; non-finite rejected), `value-units` (string or null).
  `region-data` also requires `type` in `D`, `NG`, `DF`; the route's configured respondent (or
  `fromba`) must be one of those requested.
- A missing `value` key is invalid; an explicit null is valid (D-30).

### Common

`ts` below means Arrow `timestamp[us, tz=UTC]` (Delta `timestamp`); `string` is Arrow `utf8`.
`NN` = not null.

Datasets: bronze `<route>_pages`; silver `region_hourly`, `fuel_type_hourly`,
`interchange_hourly`; quarantine `<route>`; `<route>` in snake_case (`region_data`,
`fuel_type_data`, `interchange_data`), as `table_uri` requires (`storage.py`, lines 49–50,
88–89).

### `bronze/eia/<route>_pages` — one row per page, append-only

| Column | Type | Null | Notes |
|---|---|---|---|
| `source` | string | NN | `eia` (ADR-0005, line 10) |
| `run_id` | string | NN | |
| `route` | string | NN | |
| `params` | string | NN | JSON list of `[name, value]` pairs, sorted, without `api_key`. Pairs, because names repeat. |
| `page_offset` | int64 | NN | |
| `http_status` | int32 | NN | Only successful (200) pages are stored |
| `payload` | string | NN | Response body decoded as strict UTF-8; encoding it again gives the same bytes. "As received" means after HTTP content decoding. |
| `payload_hash` | string | NN | SHA-256 hex of the body bytes |
| `requested_start`, `requested_end` | ts | null | Null in a regular run |
| `effective_start`, `effective_end` | ts | NN | Of the run; the chunk is in `params` |
| `ingested_at` | ts | NN | |
| `ingestion_date` | date32 | NN | Partition column: UTC date of `ingested_at` |

`requested_*` and `effective_*` are ADR-0005's `request_window`. Date partitioning under protocol
1/2 is tested: `test_the_partition_column_is_the_utc_date_and_files_are_partitioned`
(`tests/unit/test_eia_writers.py`), `test_bronze_round_trip_partition_and_rerun`
(`tests/integration/test_eia_writers.py`).

### Silver — one table per route (D-22), unpartitioned

| `region_hourly` | `fuel_type_hourly` | `interchange_hourly` | Type | Null |
|---|---|---|---|---|
| `respondent` (key) | `respondent` (key) | `fromba` (key) | string | NN |
| `type` (key) | `fueltype` (key) | `toba` (key) | string | NN |
| `period_start_utc` (key) | `period_start_utc` (key) | `period_start_utc` (key) | ts | NN |
| `value` | `value` | `value` | float64 | null |
| `units` | `units` | `units` | string | null |
| `is_forecast` | — | — | boolean | NN |
| `value_hash` | `value_hash` | `value_hash` | string | NN |
| `first_seen_at` | `first_seen_at` | `first_seen_at` | ts | NN |
| `last_updated_at` | `last_updated_at` | `last_updated_at` | ts | NN |
| `revision_count` | `revision_count` | `revision_count` | int32 | NN |
| `last_run_id` | `last_run_id` | `last_run_id` | string | NN |

- `is_forecast = (type == "DF")` (D-4, D-21).
- `value_hash`: SHA-256 of the compact JSON array `[value, units]`, with `value` as the shortest
  round-trip float form or `null`, and `-0.0` written as `0.0`. `is_forecast` follows from the
  key, so it is left out.
- Descriptive name fields are not stored; they stay in bronze.
- `revision_count` is 0 on insert.

### `quarantine/eia/<route>` — insert-only `MERGE` on (`route`, `record_hash`)

| Column | Type | Null | Notes |
|---|---|---|---|
| `route` | string | NN | key |
| `record_hash` | string | NN | key; SHA-256 of the canonical record JSON (sorted keys) |
| `record` | string | NN | The record as canonical JSON; exact bytes are in bronze |
| `reason` | string | NN | `invalid_record` or `conflicting_duplicate` |
| `detail` | string | null | Failing field names and error types, never input values |
| `run_id` | string | NN | First run that saw it |
| `payload_hash` | string | NN | Bronze page |
| `page_offset` | int64 | NN | |
| `quarantined_at` | ts | NN | |

### `ops/watermarks` — `MERGE` on (`source`, `route`, `respondent`)

| Column | Type | Null | Notes |
|---|---|---|---|
| `source` | string | NN | key; `eia` |
| `route` | string | NN | key |
| `respondent` | string | NN | key; the `fromba` value for `interchange-data` |
| `covered_through` | ts | NN | Start of the last hour fetched and merged |
| `updated_at` | ts | NN | |
| `run_id` | string | NN | |

One row per realised stream and respondent; the forecast stream writes none (D-38). A
watermark records coverage, not values. After a chunk's silver `MERGE` succeeds (or is
skipped because the chunk has no rows), the advance rule runs for every configured
respondent of the route. It is evaluated in Python against the rows read from the same table
handle that runs the `MERGE`, inside `retry_on_conflict`, so a concurrent commit forces a
reread and a new evaluation. The `MERGE` also updates only when
`(source.covered_through > target.covered_through)`. A disjoint chunk logs a warning with
`route`, `respondent`, `covered_through` and the chunk start.

Amended 2026-12-07 (D-43): in the paragraph above, "a concurrent commit forces a reread" means
a concurrent `MERGE`. A stale `MERGE` does not conflict after a plain append.

### `ops/pipeline_runs` — `MERGE` on `run_id`

| Column | Type | Null | Notes |
|---|---|---|---|
| `run_id` | string | NN | key |
| `source`, `command` | string | NN | `eia`, `ingest eia` |
| `mode` | string | NN | `regular` or `backfill` |
| `status` | string | NN | `running`, `succeeded`, `failed` |
| `requested_start`, `requested_end` | ts | null | |
| `effective_start`, `effective_end` | ts | null | Null if planning failed |
| `started_at` | ts | NN | |
| `finished_at` | ts | null | |
| `route_counts` | string | NN | JSON per stream: chunks, pages, rows fetched, inserted, updated, quarantined |
| `error_summary` | string | null | Fixed text, route, chunk, status code, class name. No URL, body or exception message. |

## Flow

```text
CLI: run_id, settings
 └─ read watermarks → plan ──fail──> pipeline_runs: failed; exit 1 (no request made)
     └─ pipeline_runs: running
         └─ for each stream, for each chunk (oldest first):
             1. fetch all pages        (throttle, retry, echo check, envelope, count)
             2. append bronze          (one commit, all pages of the chunk)
             3. parse the page bytes   (valid rows, quarantine, collapse duplicates)
             (Amended 2026-12-10: bronze is written before parsing, so an unexpected parser
             failure keeps the raw pages (evidence for debugging); D-31's order is unchanged.)
             4. MERGE quarantine       (insert-only; skipped if empty)
             5. MERGE silver           (skipped if empty)
             6. MERGE watermarks       (realised streams only; contiguity, retry-with-reread)
             (Amended 2026-12-09, D-51: step 4b, the quarantine-rate guard, sits between 4 and 5.)
         └─ pipeline_runs: succeeded | failed
```

Amended 2026-12-09 (D-51): the write order of a chunk is bronze, quarantine, quarantine-rate guard,
silver, watermark. If more than `QUARANTINE_MAX_SHARE` of the records read are quarantined, the guard
fails the chunk and the run, after bronze and quarantine are written and before silver and the
watermark.

Streams run in this order: `region-data` realised, `region-data` forecast, `fuel-type-data`,
`interchange-data`. The first failure stops the whole run, so a later chunk can never advance a
watermark past a failed one. Chunks are "(route, chunk)" of D-31; the two `region-data` streams
are separate units because the forecast window differs.

**Parsing and duplicates.** Rows of all pages of a chunk are grouped by natural key. Copies with
the same `value_hash` collapse into one. If a key has different hashes, all its distinct records
go to quarantine and none is merged. A conflicting key can therefore stay absent or old in
silver while the coverage watermark moves past it; the quarantine row is the trace.

**Regular run:** window per D-29; realised streams over `[start, end)`, then the separate `DF`
request up to `end + 72h`. **Backfill:** all four streams over `[start - 72h, end)`; `DF` goes no
further and writes no watermark. The planner applies no watermark or gap rule to a backfill;
watermarks move only forward and only under D-38. A disjoint backfill writes bronze, silver and quarantine and
leaves the watermark as it is.

**What a failure leaves behind**

| Failure point | Left behind | Recovery |
|---|---|---|
| Settings, arguments | Nothing (log line only) | Fix and rerun |
| Planning (no watermark, gap, future `--end`) | `pipeline_runs` failed | Backfill |
| Fetch: retries exhausted, other status, bad envelope, count mismatch | Nothing from this chunk; earlier chunks committed | Rerun |
| Key echo | Same; run aborts | Investigate before rerunning |
| After bronze, before silver | Bronze pages (and maybe quarantine rows) | Rerun appends bronze again |
| Quarantine-rate guard (D-51) | Bronze pages and quarantine rows; no silver, no watermark | Fix the cause; the next regular run refetches the window because the watermark did not move |
| After silver, before watermarks | Silver updated, watermark behind | Rerun; silver unchanged, coverage advances |
| Watermark conflicts exhausted | As above | Rerun |
| Final `pipeline_runs` write, or process killed | Row stays `running` | Known limitation |

## Idempotency & reprocessing

- **Silver:** `MERGE` on the natural key; update only when
  `(target.value_hash IS DISTINCT FROM source.value_hash)`. The hash covers every non-key
  business column and tells NULL from a number, so it is the NULL-safe change predicate. An
  unchanged rerun updates nothing, so `first_seen_at`, `last_updated_at`, `revision_count` and
  `last_run_id` keep their values. For delta-rs, an unchanged rerun adds no commit
  (`tests/integration/test_spike_sq5.py`; findings lines 346–358). An update sets `value`,
  `units`, `value_hash`, `last_updated_at`, `revision_count + 1` and `last_run_id`.
- "Identical" means: rerunning a window with the same responses on the same tables changes
  nothing. Two different lakes would differ in timestamps and run ids.
- **Bronze** appends on every run, including retries of a failed run: duplicates there are
  expected (ADR-0005, line 10). A bronze append is not repeated inside a run.
- **Quarantine:** insert-only on (`route`, `record_hash`), so reruns add nothing.
- **Watermarks:** only move forward, and only over contiguous coverage (D-38). Rerunning a
  chunk gives the same candidate, so nothing changes, `updated_at` included.
- **Rebuild:** the parser takes payload bytes, so a future rebuild command can replay bronze in
  `ingested_at` order (D-33). No such command now.

**Known limitations**

- A row deleted upstream stays in silver (D-33).
- The throttle is per process; concurrent runs are not supported (D-7).
- Added 2026-12-09: silver MERGE has no ordering guard; the last write wins, so replaying an older payload (e.g. a future rebuild from bronze) would overwrite a newer value. Regular runs always fetch fresh data, so the normal flow is unaffected.
- The `interchange-data` period and sign conventions are not verified (D-10, D-36).
- Ingestion does not detect series or respondents that stop publishing: coverage advances
  without values. This is per-series freshness over silver, required in the orchestration
  spec (D-38). A filter that wrongly matches nothing (for example a respondent code that EIA
  stops using) would look the same. Two checks mitigate misconfiguration: the recorder fails on a
  (route, respondent) with zero rows, and the real run after T10b confirms rows in each
  silver table. Runtime outages are covered by per-series freshness (orchestration spec).
- Data published more than 72 hours late is missed by regular runs, as ADR-0005 accepts
  (line 25); a backfill recovers it.
- Pages are fetched one by one; data revised during pagination without changing `total` can go
  unnoticed until the next reprocessing.

## Trade-offs

| Option | Pros | Cons | Decision |
|---|---|---|---|
| Silver `period_start_utc` vs raw label | Matches the `[start, end)` window and ADR-0005's key example (line 12) | Differs from what EIA shows; rests on a convention tested on one series | `period_start_utc`; bronze keeps the label (D-28) |
| One silver table per route vs one for all | Real column names and keys per route | Three schemas and merges | One per route (D-22) |
| Whole chunk then write vs streaming pages | Nothing partial or key-bearing is written; count checked first | A chunk is held in memory and refetched whole on failure | Chunk then write (D-31) |
| `arro3-core` vs `pyarrow` | Already installed by `deltalake` and used by the spike tests (findings, "Versions"); small | Smaller API; timestamps are built from integers (`spike_support.py`, lines 59–69) | `arro3-core` as a direct dependency (D-34) |
| Config in code vs env vars | Typed, reviewed, no new settings | A change needs a code change; departs from "configurable per source" (ADR-0005, line 11) read as runtime config | Code constants |
| Minimal `pipeline_runs` now vs later | Auditable runs from the first ingestion (ADR-0010) | One more table and two commits per run | Now (D-33) |
| `value` float64 vs decimal | No silent decimal rounding (findings lines 301–304); exact for integers up to 2^53 | Binary fractions; EIA's precision is not verified | float64; the gold spec may choose decimal |
| `value_hash` predicate vs one comparison per column | One rule for all routes; NULL-safe | A change of the canonical form would count as a revision of every row | Hash (D-19) |
| Stop at the first failed chunk vs continue other routes | No hole behind a watermark; simple | One bad route delays the others | Stop |
| Coverage watermark vs value watermark | No lock on a null last hour or a real outage; fewer moving parts (no per-series or forecast rows) | Ingestion no longer fails on a silent respondent; data published more than 72 h late is missed by regular runs, as ADR-0005 accepts (line 25); a backfill recovers | Coverage (D-38) |
| Contiguous advance vs plain maximum | A disjoint backfill cannot hide a hole | Extra rule and a read before each write | Contiguous (D-38) |
| Reject a future backfill `--end` vs clamp or accept | `covered_through` derives from chunk bounds: a future end would mark hours that have not happened as covered and, since the watermark never regresses, hide later gaps | The user must give an `--end` up to the current hour; unpublished recent hours rely on the 72 h re-pull of every regular run | Reject (D-39); `DF` beyond `end` never touches watermarks |
| Read ops tables with delta-rs vs DuckDB | No DuckDB setup or secret in ingestion; ADR-0009 restricts writers | `CLAUDE.md` wording changed in T11; the `QueryBuilder` read path is tested (T3b) | delta-rs, ops tables only |

## Testing strategy

Unit tests use `respx` (router pattern of `tests/unit/test_credentials.py`, lines 55–59), fake
keys, injected clock and sleep, and local Delta tables under `tmp_path`. Until fixtures are
recorded, hand-written bodies stand in; they prove our code, not EIA behaviour. Integration tests
use the `integration` marker and the fixtures of `tests/integration/conftest.py`. CI calls no EIA
endpoint (NFR-5).

| AC | Type | What proves it |
|---|---|---|
| AC-1 | Manual | Facet list check, recorded in requirements |
| AC-2 | Unit | Request labels 01 and 03, silver 00–02, second run over the 72 h unchanged |
| AC-3 | Unit on recorded fixtures | Per route, rows include both requested labels and none outside |
| AC-4 | Unit | Multi-page responses; each row once; missing or extra rows fail |
| AC-5 | Unit + integration | Same window twice; silver rows equal, no new commit |
| AC-6 | Unit | Revised value: one row, new value |
| AC-7 | Unit | `is_forecast`; the `DF` request writes and changes no watermark |
| AC-8 | Unit | Each retryable status and error, 400, 5 attempts, `Retry-After` cap |
| AC-9 | Unit | Request start times from the fake clock, retries included |
| AC-10 | Unit | Fake key absent from tables, logs, output and exception text |
| AC-11 | Manual | Recorder run; result written to `docs/sources.md` |
| AC-12 | Unit | Invalid record quarantined, valid ones merged |
| AC-13, AC-14 | Unit | Pure planner cases on `covered_through`: minimum over pairs, missing pair, 7-day boundary; AC-14 also asserts no request and no data tables written |
| AC-15, AC-16 | Unit | Parameters of the mocked requests |
| AC-17 | Unit | Raw, URL-encoded and base64 at three alignments inside longer text; chunk 1 committed, chunk 2 echoing |
| AC-18 | Unit | Nulls, exact and conflicting duplicates, rerun |
| AC-19 | Unit | Bad envelope; failure on page 2 |
| AC-20 | Unit | Metadata after insert, rerun, revision |
| AC-21 | Unit + integration | Older chunk ignored; two writers on Azurite, as `test_spike_sq3.py` |
| AC-22 | Unit | `pipeline_runs` rows for success and failure |
| AC-23 | Unit | Reads every `*.py` under `src/`; fails on `ZoneInfo(` |
| AC-24 | Unit | Recorder with a fake key in each encoding writes no file |
| AC-25 | Unit on recorded fixtures | `NG` at L is within 1 MWh of the sum of all fuel types at L, per respondent, and more than 1 MWh from the sum at every neighbour hour present (amended 2026-12-09) |
| AC-26 | Unit | Pure rule; disjoint, contiguous, first and multi-chunk backfills, all-null response, failed silver `MERGE`; warning content |
| AC-27 | Unit | Pure planner with a fixed `now`: later `end` rejected, equal `end` accepted |

Also: integration test of `delta_io` on Azurite (create-if-missing, partitioned append,
insert-only and update `MERGE`, protocol 1/2) and a full run twice over `az://`.

**Recorder (D-35).** The human runs it with `EIA_API_KEY`. Per request it writes the body bytes,
in binary mode, and a JSON file of the parameters without the key, after checking all bytes to be
written with `echo.contains_secret`; on a hit it writes nothing. It uses the production client
rules (no URL or exception text). All windows are a few hours long. Requests: for each route a
three-hour window (AC-3); a multi-page case for `fuel-type-data` and one for `interchange-data`
(amended 2026-12-08: one case could not answer OQ-12 for both), forced with a small `length`
rather than a large window (OQ-12, AC-4); a `DF` one; and `region-data` `NG` with `fuel-type-data` for the same
respondent and labels (AC-25). `check-added-large-files`
also applies to fixtures. Its default limit is 500 KB (pre-commit-hooks documentation; not verified
from this repository), and the repository passes no arguments (`.pre-commit-config.yaml`, line 16),
so recorded windows must stay well below it.

**Zero rows.** The recorder fails, writing nothing, if any configured (route, respondent) returns
zero rows (the `fromba` field for `interchange-data`). This is the check that validates the
`fromba` and `respondent` codes used by the filters (AC-16, OQ-12).

Then run gitleaks on the files
before committing; the pre-commit `gitleaks` hook also runs on them.

**AC-25 caveats.** That `NG` equals the fuel-type sum is not verified. If it fails, the cause may
not be the period convention; the result goes to the human, and the test is not loosened. For
the test to say anything about labels, the values must differ between adjacent labels, so it
also asserts that the sums do not match at L ± 1h.

## Decisions added during implementation

Test names are in `tests/unit/test_delta_io_merge.py` unless another file is given.

| # | Topic | Decision | Evidence |
|---|---|---|---|
| D-40 | `MERGE` keys | Added 2026-12-07: `merge` refuses, before writing, key columns that are missing or nullable in the table, and a source that repeats a key. delta-rs 1.7.0 silently inserts both rows of a new duplicate key, and a NULL key again on every run. | `test_delta_rs_alone_inserts_both_rows_of_a_new_duplicate_key`, `test_delta_rs_alone_inserts_a_null_key_again_on_every_run` (characterisation); `test_duplicate_source_keys_are_refused_and_write_nothing`, `test_unusable_keys_are_refused`, `test_nullable_key_column_is_refused` |
| D-41 | Quarantine source | Added 2026-12-07: a caller that merges into a quarantine table (T7) first deduplicates identical records on (`route`, `record_hash`), invalid records as well as conflicting duplicates; otherwise D-40 refuses the source. | `test_duplicate_source_keys_are_refused_and_write_nothing` (insert-only cases) shows the refusal. `test_deduplication_keeps_the_first_in_order_and_distinguishes_routes` (`tests/unit/test_eia_writers.py`) covers the deduplication. |
| D-42 | Commit-conflict retry | Added 2026-12-07: at most `OPS_COMMIT_ATTEMPTS` attempts on `CommitFailedError`, retried immediately with a reopened table, without backoff. The function passed to `retry_on_conflict` does the reopening. The HTTP backoff (D-6) is separate. | `test_retry_returns_the_result_after_simulated_conflicts`, `test_retry_gives_up_after_the_last_attempt`, `test_retry_does_not_retry_other_errors`, `test_a_real_conflict_is_resolved_by_reopening_and_rereading`; `test_a_stale_merge_conflicts_and_is_retried_on_a_new_handle` (`tests/integration/test_delta_io.py`). No test asserts the absence of a delay. |
| D-43 | What forces a reread | Added 2026-12-07: a stale `MERGE` conflicts after a concurrent `MERGE`, not after a plain append. Reread-on-conflict therefore holds only for tables written by `MERGE` alone, as `ops/watermarks` is. | `test_delta_rs_does_not_report_a_conflict_after_a_concurrent_append` (local tables only); concurrent `MERGE`s: `tests/integration/test_spike_sq3.py` |
| D-44 | `read_rows` | Added 2026-12-07: `read_rows` loads the whole table into memory; it is only for small ops tables. | `test_read_rows_returns_utc_datetimes_dates_and_nulls` covers the read; no test measures memory or size. |
| D-45 | Retried transport errors | Added 2026-12-08: `httpx.TimeoutException`, `httpx.NetworkError` and `httpx.RemoteProtocolError` are retried; no other exception is. A server that disconnects without a response is a transient failure, and D-6 says connection errors; httpx reports it as `RemoteProtocolError`, which also covers other protocol violations by the server. | `test_a_timeout_or_connection_error_then_200_succeeds`, `test_exhausted_connection_errors_leak_nothing`, `test_any_other_error_fails_without_a_retry` (`tests/unit/test_eia_client.py`) |
| D-46 | Redirects | Added 2026-12-08: redirects are never followed, even if the injected `httpx.Client` allows them. The key is a query parameter, so a redirect target that repeats the query would send it to another host. A redirect status fails the request without a retry. | `test_the_request_has_a_timeout_and_follows_no_redirect`, `test_any_other_status_fails_without_a_retry` (`tests/unit/test_eia_client.py`) |
| D-47 | Retry log | Added 2026-12-08: one warning line per retry, with the route, the attempt, the status code or error class and the wait; never the URL (NFR-4). | `test_retries_are_logged_without_url_or_key` (`tests/unit/test_eia_client.py`) |
| D-48 | Page cap | Added 2026-12-09: a chunk is at most `MAX_PAGES` (50) pages, 250,000 rows at length 5,000, far above a 7-day chunk. A chunk fails if `ceil(total / length)` is above it (checked on the first page, before any further request), and also if the page counter reaches it before `total` is met (short pages). Without it, a huge `total` would keep the loop running. The value is a design choice, not derived from EIA. | `test_a_total_that_needs_too_many_pages_fails_after_the_first_request`, `test_the_largest_total_within_the_cap_is_accepted`, `test_total_one_page_over_the_cap_fails`, `test_short_pages_cannot_loop_past_the_cap` (`tests/unit/test_eia_pagination.py`) |
| D-49 | Hash text | Added 2026-12-09: `value_hash` and `record_hash` are SHA-256 over the UTF-8 bytes of compact JSON written with `ensure_ascii=True` (pure ASCII, so no platform dependence). `value_hash` writes the value as `float.__repr__` (`25278.0`, never `25278`) and refuses a non-finite value; `record_hash` sorts keys and writes `NaN` rather than failing, so an invalid record still reaches quarantine. | `test_value_hash_has_a_fixed_canonical_text_and_digest`, `test_record_hash_has_a_fixed_canonical_text_and_digest`, `test_record_hash_does_not_crash_on_a_non_finite_value_or_a_lone_surrogate` (`tests/unit/test_eia_tables.py`) |
| D-50 | Row models | Added 2026-12-09: row models are strict. `value` is an ASCII numeric string or null (a JSON number is invalid), `-0` is stored as `0.0`, `value-units` is required like `value` (explicit null valid, missing key invalid), the respondent (`fromba` for `interchange-data`) must be a configured one, `period` stays the raw label (conversion to `period_start_utc` is the parser's, T6b), unknown fields are ignored. | `tests/unit/test_eia_rows.py` |
| D-51 | Quarantine-rate guard | Added 2026-12-09 (FR-7 amended, AC-28): if more than 5% of the records read in a (route, chunk) are quarantined (invalid records and conflicting duplicates), the chunk fails AFTER bronze and quarantine are written and BEFORE the silver `MERGE` and the watermark advance; the run fails like any failed chunk. Without it, a source format change would quarantine everything while the watermark advances, and the window would drop out of the 72 h re-pull: data silently marked as covered. The evidence stays in bronze and quarantine; once fixed, the next regular run refetches the window because the watermark did not move. `QUARANTINE_MAX_SHARE = 0.05` and the check, a pure function, are in `quarantine.py` (T7; moved from `sources/eia/config.py` and `writers.py` by spec 003 T1c); T10a wires it into the run order. The share is `len(ParsedChunk.quarantine) / rows_read`, before the D-41 deduplication, compared as an exact fraction (exactly 5% passes; zero rows read passes). | `tests/unit/test_eia_writers.py` (boundary tests) |
| D-52 | Scope of a conflict | Added 2026-12-10, narrows D-43: delta-rs 1.7.0 raises on a stale `MERGE` when the concurrent `MERGE` touched the same key, including two inserts of a new key, but two `MERGE`s on different keys can both commit. This is enough for ops tables: a watermark decision reads only its own key. A writer that decides not to write gets no conflict; it can then only be behind, never move coverage back. | `test_a_concurrent_newer_value_forces_a_reread_and_is_kept`, `test_a_concurrent_first_watermark_is_not_duplicated` (`tests/unit/test_ops_watermarks.py`); `tests/integration/test_ops.py` (two processes on Azurite) |

## Related ADRs

0001 (Delta, protocol), 0005 (late and revised data), 0009 (single writer), 0010 (ops in Delta),
0011 (storage URIs), 0012 (logging). No new ADR is proposed.
