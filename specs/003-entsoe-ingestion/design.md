# 003 — ENTSO-E ingestion: Design

## Overview

`gridcarbon ingest entsoe` plans a window and, for each (dataset, zone), splits it into chunks of
at most 7 days. For each chunk it makes one request, checks the response, then writes bronze,
quarantine, silver and the coverage watermark, in that order (D-4, D-22). All Delta writes go
through delta-rs (ADR-0009) and all paths through `storage.table_uri`. `D-n`, `FR-n`, `AC-n` and
`OQ-n` refer to `requirements.md` of this spec; "002 D-n" refers to spec 002.

Terms: a **window** is `[start, end)` in UTC hours. A **dataset** is `actual_load` (`A65`),
`generation_by_type` (`A75`) or `day_ahead_price` (`A44`). A **pair** is (dataset, zone); there
are nine. A **published point** is one `Point` element; an **interval** is one `resolution` step
after `A03` expansion. The run's **end** is the effective window's end.

What the recorder run of 2026-12-16 verified about ENTSO-E (`docs/sources.md`, "ENTSO-E recorder
run"; decisions D-28 to D-34), and what is still not verified. "Case" is a file in
`tests/fixtures/entsoe/`.

| Item | State |
|---|---|
| EIC codes | **Verified** (D-28): DE-LU `10Y1001A1001A82H`, FR `10YFR-RTE------C`, ES `10YES-REE------0` return data for all three datasets. A wrong code is not an error (below). |
| Domain parameters | **Verified** (D-28): `A65` `outBiddingZone_Domain`; `A75` `in_Domain` alone, which also returns the out-domain (consumption) series; `A44` `in_Domain` + `out_Domain`. |
| `periodEnd` exclusive; clipping | **Verified** (D-32): exclusive; `A65` and `A75` clipped to the request; `A44` returns whole local delivery days overlapping it. |
| Resolutions and curve types | **Verified** (D-29): `PT15M` and `A03` everywhere in 2026-12; a document may mix `PT60M` and `PT15M` (`mtu_change_candidate_day_ahead_price_de_lu`). |
| `A03` omits repeated points; `Period` / `position` arithmetic | **Verified** (D-29, D-32), also on the 25-hour day (`dst_*`, 100 positions). |
| Root elements | **Verified**: `GL_MarketDocument` for `A65` and `A75`, `Publication_MarketDocument` for `A44`; timestamps `YYYY-MM-DDTHH:MMZ`. |
| No data = HTTP 200, `Acknowledgement_MarketDocument`, reason 999 | **Observed** (D-30), and **an unknown EIC code returns the same answer**. HTTP 400 + 999 was **not** observed. |
| Element names for direction, PSR type, sequence, units | **Verified** (D-33): see "Silver". |
| Token echo; paging; compression; response size | **Verified** (D-31, D-34): no echo, no paging, gzip for data, 1.3 MB for 7 days of `A75` DE-LU. |
| 400 requests per minute; one year per request | Documented, not observed (D-26). The two pages disagree on token or IP; both are binding. The one-year limit is from a secondary source. |
| What sequences 1 and 2 of DE-LU `A44` mean | **Not known.** Two different series for every interval; silver keeps both (D-33). |
| What produces HTTP 400 | **Not known.** A wrong EIC code does not. |
| The Python XML-security page | **Not read, and moot** (2026-12-17): a body with a `DOCTYPE` is refused before parsing, so no entity is ever defined (D-31); see "XML parsing". |

## Components & files

### Refactor (first task, D-14)

**Move-only.** No logic change in the same PR, and spec 002 tests change imports only. "Move-only"
means code moves unchanged, except for the parameters D-14 requires of the HTTP core (throttle, key
parameter name, error classes, log names) and keeping one of two equivalent copies of the Arrow
helpers (`writers.py`, `ops.py`). No clean-up, renaming of behaviour or new feature.

| Neutral module | Moves into it | From | What stays per source |
|---|---|---|---|
| `src/gridcarbon/coverage.py` | `HOUR`, `Mode`, `Stream`, `AdvanceOutcome`, `CoverageAdvance`, `advance`, `floor_hour`, the UTC / hour / alignment checks, `PlanError` and its subclasses, `split(window, size)` | `sources/eia/planner.py` | Stream constants, `Plan`, `StreamPlan`, `plan`, regular and backfill windows, `chunk(window)` (now calls `split`), request labels |
| `src/gridcarbon/sources/transport.py` | Throttle, retry, no redirects, key echo check, safe errors; retry, backoff and timeout constants; `RETRYABLE_STATUSES` | `sources/eia/client.py`, `sources/eia/config.py` | URL, parameters, pagination, error classes, log event name |
| `src/gridcarbon/quarantine.py` | `QuarantineRecord`, `QUARANTINE_SCHEMA`, `QUARANTINE_KEYS`, `QUARANTINE_MAX_SHARE`, `QuarantineShareError`, `check_quarantine_share`, `deduplicate_quarantine`, `quarantine_table`, `merge_quarantine` | `sources/eia/parser.py`, `writers.py`, `config.py` | `quarantine_uri`, `open_quarantine` |
| `src/gridcarbon/hashing.py` | `value_hash`, `record_hash` and their canonical JSON | `sources/eia/tables.py` (module removed) | — |
| `src/gridcarbon/arrow.py` | `strings`, `longs`, `timestamps`, `table_from(schema, columns)` | private helpers of `writers.py` and `ops.py` | Schemas |
| `src/gridcarbon/echo.py` | Unchanged; already neutral | — | — |
| `src/gridcarbon/ops.py` | Gains `OPS_COMMIT_ATTEMPTS`; imports `coverage` and nothing from `sources/` | `sources/eia/config.py` | — |

`hashing.py` and `arrow.py` go beyond the list in D-14: without them `sources/entsoe` would import
`sources/eia` or copy the helpers a third time.

**The shared HTTP core.**

```python
SourceClient(http, key, *, key_param, min_interval, error, echo_error, logger_name, retry_event,
             clock=time.monotonic, sleep=time.sleep)
SourceClient.fetch(label: str, url: str, params: Params) -> bytes   # one HTTP 200 body
```

`key_param` is `api_key` or `securityToken`; the key is added only inside the send call.
`min_interval` is the throttle parameter. `error` and `echo_error` are the source's exception
classes, so `EiaError` and `KeyEchoError` keep their names, messages and hierarchy (the class name
is stored in `pipeline_runs`). `logger_name`, `retry_event` and `label` keep EIA's log lines as
they are. `EiaClient` keeps its public methods and delegates `fetch`.

**Proof of no behaviour change (FR-16, AC-26).**
- The only edits to spec 002 tests and to `tests/tools/record_eia_fixtures.py` are import lines.
  The task's diff of `tests/` is reviewed for that; any other change is a stop.
- Names that tests patch stay attributes of the same modules: `ingest.EiaClient`,
  `ingest.parse_chunk`, `ingest.merge_silver`, `ingest.record_run`, `EiaClient.fetch_chunk`,
  `ops.advance`, `ops.merge`, `ops.read_rows`.
- `chunk(window)` keeps its signature. No schema, table path, log event or error text changes.
- Unit and integration suites pass, plus `ruff` and `mypy --strict`.
- The same task corrects the D-41 note in `specs/002-eia-ingestion/design.md`
  (`test_deduplication_keeps_the_first_in_order_and_distinguishes_routes` exists).

### ENTSO-E

| Path | Responsibility |
|---|---|
| `src/gridcarbon/sources/entsoe/config.py` | Typed `Final` constants (below). |
| `.../planner.py` | Pure: window from coverage, chunks per dataset, `A44` horizon. |
| `.../requests.py` | Pure: parameters per (dataset, zone, chunk), without the token. Shared with the recorder. |
| `.../client.py` | `EntsoeClient`: one request per chunk through `SourceClient`; `EntsoeError`. |
| `.../documents.py` | Pure: strict UTF-8, `DOCTYPE` refusal, XML parse (`parse_root`), root name, no-data classification. |
| `.../parser.py` | Pure: `parse_chunk(dataset, zone, body)` → `ParsedChunk(rows_read, silver, quarantine)`; `Period` and curve checks (`ParseError`), `A03` expansion, duplicates. |
| `.../models.py` | Pydantic v2 models: one header model per dataset (`LoadHeader`, `GenerationHeader`, `PriceHeader`) and `PointValue`. |
| `.../writers.py` | Bronze append, silver schemas and `MERGE`, table URIs. |
| `.../ingest.py` | One run: plan, chunks, write order, counts, end-of-run no-data check. |
| `src/gridcarbon/ops.py` | `RunError` gains an optional `detail`. It holds only values that come from config (dataset and zone names), never exception, response or user text. No schema change. |
| `src/gridcarbon/cli.py` | `ingest entsoe [--start] [--end]`, using `require_entsoe_api_token()`. |
| `tests/tools/record_entsoe_fixtures.py`, `tests/fixtures/entsoe-raw/` | Recorder, and its output: raw bodies, git-ignored and never committed (D-27). |
| `tests/tools/sanitize_entsoe_fixtures.py`, `tests/fixtures/entsoe/` | Sanitizer and the committed fixtures: the raw bytes with every `<quantity>` and `<price.amount>` text replaced by a deterministic synthetic value in the same format (D-27). Pure, no network, reads only `entsoe-raw/`, refuses a non-empty output folder, re-runs the token echo check on its output, and fails if an original value is left. These are the only measured values in the design (`quantity` for `A75` and `A65`, `price.amount` for `A44`). |
| `.gitattributes`, `.pre-commit-config.yaml` | Extend the EIA fixture rules (`-text`, no whitespace fixers) to `tests/fixtures/entsoe/`. |

The run loop and failure recording are written again for ENTSO-E rather than shared: the two
sources differ in paging, empty answers and end-of-run checks. **Deliberate deferral:** extract a
shared run loop when the third source (Open-Meteo, spec 004) arrives. No new dependency.

**Constants** (`sources/entsoe/config.py`)

| Constant | Value | Source |
|---|---|---|
| Zones | `DE-LU`, `FR`, `ES`, with their EIC codes | D-1, D-28 |
| Resolutions accepted | `PT15M`, `PT30M`, `PT60M` | D-9, D-29 |
| Datasets | `actual_load`, `generation_by_type`, `day_ahead_price` | D-2 |
| Minimum interval between request starts | 1 s | D-13 |
| Reprocessing window; maximum gap | 72 h; 7 days | D-6, D-7 |
| Chunk | 7 days | FR-5, D-26 |
| `A44` horizon | 48 h | D-16 |
| Maximum quarantine share | 5% (shared) | D-5 |
| Attempts; backoff; `Retry-After` cap; timeout | 5; 1 to 60 s; 60 s; 30 s (shared) | NFR-2, NFR-6 |

**Requests.** Base URL `https://web-api.tp.entsoe.eu/api`. `periodStart` and `periodEnd` are
`yyyyMMddHHmm` in UTC, taken directly from the chunk's bounds (always `...00`). `securityToken`
is added at send time.

| Dataset | `documentType` | `processType` | Domain parameters (value: the zone's EIC) | Other |
|---|---|---|---|---|
| `actual_load` | `A65` | `A16` | `outBiddingZone_Domain` | — |
| `generation_by_type` | `A75` | `A16` | `in_Domain` | no `psrType` filter; the response also holds the out-domain (consumption) series |
| `day_ahead_price` | `A44` | — | `in_Domain` and `out_Domain`, same code | `contract_MarketAgreement.type=A01` |

`curveType` is not sent; the parser handles what the response declares.

**Verified in code (T4, 2026-12-16).** `sources/entsoe/config.py` and `requests.py` no longer mark anything
as provisional: the EIC codes, every `processType`, the domain parameters, `contract_MarketAgreement.type`,
the base URL and the exclusive `periodEnd` were all accepted by the recorder run, and no value had to
change. `periodEnd` is sent as the chunk's end, unchanged. A unit test (`test_recorded_requests_equal_what_the_code_builds`)
rebuilds each recorded request from the `.meta.json` files. What this does not prove is that a code
is *the* right one: a wrong code returns HTTP 200 + 999, like a gap (D-30), so the guard is that every
pair must return data in a regular run.

**Chunk size.** 7 days, as in spec 002: a chunk is the unit of retry, of the guard and of memory
(at 15 minutes, 672 intervals per series). The documented limit is one year per request (D-26). A regular run's window is at most 7 days, so `A75` and `A65` need
one chunk per zone; `A44`, with 48 h more, can need two. An `A44` response reaches whole local
delivery days (D-32), so its intervals can start before the chunk and end after it.

**Planner** (pure; `now` and coverage passed in)
- Regular: `end = floor_hour(now)`. Every pair needs a `covered_through`. `base` is the minimum
  over the nine pairs; if `end - (base + 1h) > 7 days`, fail. `start = min(base + 1h, end - 72h)`.
  `A65` and `A75` cover `[start, end)`; `A44` covers `[start, end + 48h)`.
- Backfill: `end` later than `floor_hour(now)` or unaligned bounds are rejected before any
  request. Every dataset, `A44` included, covers `[start - 72h, end)`.
- Coverage (`coverage_chunk(chunk, end)`; `None` for a chunk at or after `end`): the watermark call gets the chunk clipped to `[chunk.start, min(chunk.end, end))`,
  so `covered_through` is never later than `end - 1h`. A chunk starting at or after `end` makes
  no call. `ops.advance_watermarks` is unchanged. Coverage stays hour-aligned for sub-hourly
  data (D-11).

### XML parsing

**Parser (OQ-12):** `xml.etree.ElementTree` from the standard library, already used by
`sources/credentials.py`. No new dependency; **`defusedxml` is not proposed.**

Observed locally on 2026-12-10, Python 3.12.16 with Expat 2.9.0, Windows:

| Probe | Result |
|---|---|
| Nested entities ("billion laughs"), 512 bytes | `ParseError`: input amplification limit breached |
| Quadratic blow-up, 56 KB | `ParseError`: the same |
| Smaller nested entities, 347 bytes | Parsed, expanding to 1,000,000 characters |
| External entity pointing at a local file | `ParseError: undefined entity`; the file is not read |
| External DTD reference | Parsed; the probe does not prove that nothing was fetched |

So amplification is capped, not prevented, by Expat alone. The Python documentation page for XML
security (<https://docs.python.org/3.12/library/xml.html#xml-security>) was never read, and
**the question is closed as moot (2026-12-17)**: in our code a body containing `<!DOCTYPE` fails the
chunk before parsing, which removes entity definitions altogether, so none of the probes above can
reach the parser. That ENTSO-E sends none was checked by the recorder: none of the 16 saved bodies
holds a `DOCTYPE` (D-31). `test_entsoe_documents.py` runs the billion-laughs, external-entity and
external-DTD bodies through the refusal (`test_a_doctype_is_refused_before_parsing`).

**Reading a document.** `documents.parse_root` refuses a body that is not strict UTF-8, holds a
`DOCTYPE` or is not well-formed XML. The root's local name must be the dataset's expected market
document (`GL_MarketDocument` for `A65` and `A75`, `Publication_MarketDocument` for `A44`);
`documents.classify` has already taken `Acknowledgement_MarketDocument` out as no data (or failed
the chunk), and an acknowledgement given to the parser fails it, so it never counts as data.
Anything else fails the chunk. Elements are matched by local name, because the namespace differs per
document type and version (three namespaces were seen). The element names the parser reads:

| | `A65` | `A75` | `A44` |
|---|---|---|---|
| Value | `quantity` | `quantity` | `price.amount` |
| In domain | — | `inBiddingZone_Domain.mRID` | `in_Domain.mRID` |
| Out domain | `outBiddingZone_Domain.mRID` | `outBiddingZone_Domain.mRID` | `out_Domain.mRID` |
| Production type | — | `MktPSRType/psrType` | — |
| Unit | `quantity_Measure_Unit.name` | `quantity_Measure_Unit.name` | `currency_Unit.name`, `price_Measure_Unit.name` |
| Sequence | — | — | `classificationSequence_AttributeInstanceComponent.position` |

**Per `Period`** (D-18, D-25), in this order; any violation raises `ParseError` and fails the chunk:
1. `timeInterval` start and end in `YYYY-MM-DDTHH:MMZ` (UTC; seconds are not accepted, none was
   seen), `resolution` in `PT15M`, `PT30M`, `PT60M`; the length must be a whole number `n` of
   resolutions, at least one and at most 366 days (a guard: one point forward-filled over an absurd
   `Period` would otherwise expand without bound; observed Periods are at most the chunk).
2. The curve type of the `TimeSeries` is `A01` or `A03`; anything else, or none, fails.
3. Every `Point` has a `position` that is a plain run of digits; none repeated.
4. `A01`: exactly `n` points, positions 1 to `n`.
5. `A03`: position 1 present, all positions in 1 to `n`. Each point fills forward to the next
   published one, the last to `n`. Points may arrive in any order and are sorted.
6. Interval start = `timeInterval.start + (position - 1) × resolution`, in UTC arithmetic. No time
   zone is involved, also on the 25-hour day.

A `TimeSeries` may hold several `Period`s; each is checked and filled on its own, and a fill never
crosses into the next `Period`.

**Records and quarantine** (D-21, FR-11). The share's denominator is the number of published
points (`rows_read`). A point with a missing or non-finite quantity or price is invalid (a decimal
text is required; `nan`, `inf`, a comma or an empty text are not); negative prices and zero are valid.
An invalid `TimeSeries` header puts all its points in quarantine. A header is invalid when:
a domain it names is not the requested zone's code; `A65` has no out-domain; `A75` has both domains
or neither, or no production type; `A44` lacks an in- or out-domain; a unit, currency or price unit
is missing. Points are validated for the header and value only after the structural checks above.
**An invalid point yields no silver rows**: its span (to the next published point) is left empty and
the value before it is not carried over it. Rows are grouped by silver key: equal values (and units)
collapse; different values withhold that key from silver and quarantine each published point behind
it once, even if it sits behind several conflicting keys. The same point's other intervals are kept.
Quarantine records are in the order of the published points.

The shared guard is called with the label `<dataset>/<zone>`, so its error names both and the share
(AC-14). Its signature does not change.

**Which intervals are kept.** Every interval of the response, also outside the requested chunk
(decided, D-32: an `A44` response always reaches outside it).

**What counts as data** (D-17): at least one valid interval whose start lies in
`[chunk.start, min(chunk.end, end))`. Intervals outside the chunk or at or after `end` are stored
but do not count.

**No-data acknowledgement** (FR-10, D-26, D-30; **observed**). Code 999 alone is not the signal. It
takes all three: HTTP 200, root `Acknowledgement_MarketDocument`, and every `Reason/code` equal to
`999`. HTTP 400 with code 999 is a failed request, never "no data" (a defensive rule: 400 + 999 was not
observed). A recognised answer yields no points, so the chunk has no data. Any other acknowledgement
raises `EntsoeError` after bronze. The reason text is not matched and never logged (it comes from the
response).

**Corrected by the evidence:** a wrong EIC code is **not** a 400. It returns the identical answer
(HTTP 200, code 999). So this recognition cannot tell a wrong code from a gap, and the only guard is the
end-of-run check (D-23), which regular runs have and backfills do not. The parser is not involved.

## Data contracts

### Common

`ts` is Arrow `timestamp[us, tz=UTC]`; `NN` = not null. Datasets: bronze
`<dataset>_pages`; silver and quarantine `<dataset>`; source `entsoe`.

### `bronze/entsoe/<dataset>_pages` — one row per response, append-only

The columns of spec 002's bronze, in the same order.

| Column | Type | Null | Notes |
|---|---|---|---|
| `source` | string | NN | `entsoe` |
| `run_id` | string | NN | |
| `route` | string | NN | the dataset |
| `params` | string | NN | Sorted JSON pairs, without `securityToken`; holds the zone's EIC and the chunk |
| `page_offset` | int64 | NN | 0; no request paged (D-34) |
| `http_status` | int32 | NN | 200 |
| `payload` | string | NN | Body decoded as strict UTF-8 |
| `payload_hash` | string | NN | SHA-256 of the body bytes |
| `requested_start`, `requested_end` | ts | null | Null in a regular run |
| `effective_start`, `effective_end` | ts | NN | Of the run |
| `ingested_at` | ts | NN | |
| `ingestion_date` | date32 | NN | Partition column |

### Silver — one table per dataset, unpartitioned

**Keys are fixed by the recorder evidence (D-33, OQ-10).** The key of each table is its `key` columns.

| Column | `actual_load` | `generation_by_type` | `day_ahead_price` | Type | Null |
|---|---|---|---|---|---|
| `zone` | key | key | key | string | NN |
| `psr_type` | — | key | — | string | NN |
| `direction` (`generation` / `consumption`) | — | key | — | string | NN |
| `sequence` (`classificationSequence` position: `"1"`, `"2"` for DE-LU; `""` for FR and ES) | — | — | key | string | NN |
| `period_start_utc` | key | key | key | ts | NN |
| `resolution` (`PT15M`, `PT30M`, `PT60M`) | key | key | key | string | NN |
| `value` | ✓ | ✓ | ✓ | float64 | NN |
| `units` (`MAW` for load and generation; `EUR/MWH` for prices) | ✓ | ✓ | ✓ | string | NN |
| `value_hash`, `first_seen_at`, `last_updated_at`, `revision_count`, `last_run_id` | ✓ | ✓ | ✓ | as spec 002 | NN |

The parser's `SilverRow` holds all of `zone`, `psr_type`, `direction`, `sequence`, `period_start_utc`,
`resolution`, `value`, `units`, `value_hash`, with `""` where a table has no such column; the writers
(T6b) take the columns of their table.

- `direction`: `generation` if the series names an in domain (`inBiddingZone_Domain`), `consumption`
  if it names an out domain; both or neither is an invalid header. **Verified**: the same production
  type appears in both (`B10` in all three zones, `B25` in FR and ES, `B05` in FR), so without it two
  series would collide. `A65` has only an out domain and no `direction` column.
- `sequence`: DE-LU publishes two series for every interval (positions 1 and 2) with different values;
  FR and ES publish none. What they mean is not known; both are kept, and gold chooses. `auction.type`,
  `businessType`, `contract_MarketAgreement.type`, currency and price unit never varied, so they are not
  in the key; a change shows up as a different `units` or a conflict. `TimeSeries/mRID` is a running
  number per document and is not used.
- `value_hash` covers `value` and `units`, as in spec 002. `MERGE` updates only when it differs
  (FR-13). Whether a point was forward-filled is not stored.

### `quarantine/entsoe/<dataset>` — insert-only `MERGE` on (`route`, `record_hash`)

The shared schema of spec 002: `route` (dataset), `record_hash`, `record`, `reason`
(`invalid_record`, `conflicting_duplicate`), `detail`, `run_id`, `payload_hash`, `page_offset` (0),
`quarantined_at`. `record` is canonical JSON of the published point **with** its raw series header
(the in and out domain, production type, units, currency, price unit and sequence, as read, not as
validated), the zone, `Period` start, resolution and position, so that equal quantities in different
series do not collapse.

### `ops/watermarks` — unchanged schema, `MERGE` on (`source`, `route`, `respondent`)

| Column | ENTSO-E value |
|---|---|
| `source` | `entsoe` |
| `route` | the dataset |
| `respondent` | the zone name (`DE-LU`, `FR`, `ES`), not the EIC |
| `covered_through` | Start of the last hour covered, never after run `end - 1h` |

Rules as 002 D-38, with two differences: a chunk with no data does not call the advance, and the
chunk is clipped to the run's `end`.

### `ops/pipeline_runs` — unchanged schema

`source` `entsoe`, `command` `ingest entsoe`. `route_counts` has one entry per dataset, summed
over zones: chunks, pages (bronze rows), rows fetched (published points), inserted, updated,
quarantined (points). A backfill adds `empty_zones` (zone names) to the entry of a dataset for which some zone had no data in the whole window, and only then (D-35). `error_summary` is class name, dataset, chunk and status as today, plus
`detail`: the zone for a failed chunk, or the empty pairs. All are our own constants.

## Flow

```text
CLI: run_id, settings
 └─ read coverage → plan ──fail──> pipeline_runs: failed; exit 1 (no request made)
     └─ pipeline_runs: running
         └─ for each dataset, for each zone, for each chunk (oldest first):
             1. fetch                  (throttle, retry, status, echo check)
             2. decode as strict UTF-8 (failure: nothing written)
             3. append bronze
             4. parse                  (root, DOCTYPE, XML, curves; intervals, quarantine)
             5. MERGE quarantine       (skipped if empty)
             6. quarantine-rate guard
             7. MERGE silver           (skipped if empty)
             8. advance watermark      (only if the chunk has data; clipped to run end)
         └─ regular run only: pairs without data in any chunk? ──yes──> failed, naming each
         └─ pipeline_runs: succeeded | failed
```

Dataset order: `actual_load`, `generation_by_type`, `day_ahead_price`. Zone order: `DE-LU`, `FR`,
`ES`.

**End-of-run no-data check (D-23).** The run keeps one flag per pair: some chunk had data. After
the last chunk of a regular run, the pairs without it raise `NoDataError`, which goes through the
same failure recording as any error: `status=failed`, counts kept, `error_summary` naming each
pair. Exit code 1. Other pairs' silver rows and watermarks stay committed. A technical failure
stops the loop before the check, so the check never replaces its error. A backfill skips it, but logs one warning per empty pair and records the zones in `route_counts` (`empty_zones`, D-35): the run still succeeds.

**What a failure leaves behind**

| Failure point | Left behind | Recovery |
|---|---|---|
| Settings, arguments | Nothing (log line only) | Fix and rerun |
| Planning (no watermark, gap, future `--end`) | `pipeline_runs` failed | Backfill |
| Fetch: retries exhausted, other status (400, 401, ...) | Nothing from this chunk; earlier chunks stay | Rerun; for 400, fix the request |
| Token echo; body not UTF-8 | Same; run stops | Investigate |
| After bronze: `DOCTYPE`, XML, root, curve, `Period` header, other acknowledgement | Bronze row; nothing else | Investigate the payload; fix; rerun |
| Quarantine-rate guard | Bronze and quarantine; no silver, no watermark | Fix; the next run refetches |
| Silver or watermark write | Earlier steps | Rerun; `MERGE` makes it safe |
| No data for a pair (end of run) | Everything else committed; that watermark unchanged | Wait for publication or check the request; after 7 days, backfill or the runbook |
| Final `pipeline_runs` write, or process killed | Row stays `running` | Known limitation (002) |

A temporary ban for exceeding the rate limit lasts about 10 minutes (finding 4), longer than the
retries, so the run fails and the next one recovers.

## Idempotency & reprocessing

- Silver: `MERGE` on the key; update only on a changed `value_hash`. An unchanged rerun adds no
  commit (NFR-7).
- Bronze appends on every run, also for chunks that fail.
- Quarantine: insert-only, so reruns add nothing.
- Watermarks only move forward, over contiguous coverage; no data never moves them.
- Every regular run re-pulls at least 72 hours; `A44` also the next 48.
- Rebuild from bronze stays possible: the parser takes payload bytes. No command now.

**Known limitations**

- An hour published again at another resolution keeps both versions; gold must use the finest
  resolution that fully covers the hour (D-20). This is a requirement on the gold spec.
- An upstream outage that covers a whole 7-day chunk stalls coverage; no override (D-24). The
  runbook note (`docs/runbook.md`) is written in the docs task.
- One pair more than 7 days behind blocks the regular run for all nine.
- A pair with persistent no data makes every regular run fail, although the others advance.
- Integrity checks cannot see a missing `TimeSeries` or `Period`, or trailing points an `A03`
  response should have had.
- Rows deleted upstream stay in silver. A series key that disappears (for example a `sequence`)
  keeps its old rows.
- Data published more than 72 hours late is missed by regular runs; a backfill recovers it.
- `MERGE` has no ordering guard: replaying an old payload would overwrite a newer value.
- The throttle is per process; concurrent runs are not supported (D-8).
- Partial lag inside a window with data is marked as covered (D-17).

## Trade-offs

| Option | Pros | Cons | Decision |
|---|---|---|---|
| Shared HTTP core vs a copied client | One place for the secret rules | EIA code changes, guarded by its tests | Shared (D-14) |
| Own run loop vs a shared one | Each source stays readable; no premature abstraction | Some duplication of failure recording | Own |
| Standard-library XML vs `defusedxml` | No dependency | Relies on Expat's limits, plus our `DOCTYPE` refusal | Standard library |
| Parse after bronze vs before | The evidence is kept | Bronze holds bodies that never reach silver | After (D-22) |
| Expand `A03` in silver vs in gold | Gold needs no XML semantics | More rows; filled values are not marked | Silver (D-10) |
| Zone name vs EIC as key | Readable; stable if a code changes | Mapping lives in config | Name |
| One bronze table per dataset vs per (dataset, zone) | Same layout as spec 002 | Zone only in `params` | Per dataset |

## Testing strategy

Unit tests use `respx`, a fake token, injected clock and sleep and local Delta tables. Since the
recorder run (2026-12-16) the parser tests also run on the sanitized fixtures; hand-written XML
proves our code only (violations, edge cases) and copies shapes seen in the fixtures. Integration tests run against Azurite. CI calls
no ENTSO-E endpoint (NFR-5).

| AC | Type | What proves it |
|---|---|---|
| AC-1 | Unit on fixtures | Nine pairs requested with the table's parameters; rows in each silver table |
| AC-2 to AC-5 | Unit | Pure planner and CLI cases: arguments, 72 h, minimum coverage, missing pair, 7-day boundary |
| AC-6, AC-37 | Unit | Failure in a later chunk: earlier committed, nothing later, original error |
| AC-7 | Unit on fixtures | Payload bytes round trip; no token in `params` |
| AC-8 | Unit | Mixed resolutions, same start, two rows |
| AC-9, AC-34, AC-35, AC-39 | Unit | Pure parser cases per rule; the run keeps bronze only |
| AC-10, AC-11 | Unit | No-data and other acknowledgements, 200 and 400 |
| AC-12, AC-14, AC-36 | Unit | Invalid and conflicting points; 5% boundary on points, with an `A03` case that expansion would flip |
| AC-13, AC-38 | Unit | Cut-off body, wrong root, non-UTF-8 |
| AC-15, AC-16 | Unit + integration | Same window twice; revision metadata |
| AC-17 | Unit | Negative price |
| AC-18, AC-19, AC-29 | Unit + integration | Watermark rows, clipping, sub-hourly data, older and concurrent writes; EIA rows unchanged |
| AC-20 | Unit | `pipeline_runs` rows and no secret |
| AC-21, AC-22 | Unit | Shared core with `securityToken`: spacing, retryable and other statuses, redirect |
| AC-23, AC-24 | Unit | Fake token in each encoding; search of every table, log and message |
| AC-25 | Unit | Recorder writes nothing on an echo |
| AC-26 | Unit + integration | Spec 002 suites, import-only diff |
| AC-27, AC-28 | Manual | Recorded in `docs/sources.md` |
| AC-30 | Unit | No `A44` request past the backfill window |
| AC-31 to AC-33 | Unit | No-data chunks, the end-of-run check with two empty pairs, partial lag |
| AC-40 | Unit | One 999 body with 200 and with 400 |

Also: external-entity, amplification and `DOCTYPE` tests; a full run twice over `az://`.

**Recorder (D-15).** Run on 2026-12-16 (results: `docs/sources.md`; exit 2 because the deliberate 400 case
returned HTTP 200). The human runs it with `ENTSOE_API_TOKEN` from the environment. It follows
spec 002's rules: check every byte for the token, write nothing on a hit or on any failed check,
never print a URL or body. Windows are one day, so that files stay small:
1. each of the nine pairs, recent window: must return data (OQ-1, OQ-2, OQ-10);
2. a window with a DST change, one request per dataset (OQ-7);
3. a window with no data, for example far in the future (OQ-3), and one invalid request (HTTP
   400), recorded as expected failures;
4. one 7-day `A75` request, whose size is reported and not stored (OQ-6).
It reports resolutions, curve types, series header elements and any `DOCTYPE` (OQ-4: echo result).

**Real run (AC-28).** A backfill, a regular run and a rerun; rows per pair, rerun counts,
watermarks, publication lag and a token search over logs and bronze go to `docs/sources.md`, "ENTSO-E
real run (spec 003)", where T9 prepared the questions. The human runs it in PR3 (moved from PR2, 2026-12-17).

## Open questions

| OQ | Question | State |
|---|---|---|
| OQ-1 | EIC codes and domain parameters | Decided, D-28 |
| OQ-2 | Resolutions and curve types | Decided, D-29 |
| OQ-3 | No-data acknowledgement format | Decided, D-30; HTTP 400 never observed |
| OQ-4 | Token echo | Decided, D-31 |
| OQ-6 | Limits | Decided (D-26); paging, compression and size observed, D-34 |
| OQ-7 | UTC across DST; clipping or whole days | Decided, D-32 |
| OQ-8 | Revisions and publication lag | Open: real run; `revisionNumber` was 1 in every recorded document |
| OQ-10 | Natural keys | Decided, D-33 |
| OQ-12 | XML parser | Decided: standard library (design approved 2026-12-10); the Python XML-security page is moot because `DOCTYPE` is refused |
| OQ-13 | Terms of use | Fixtures decided (D-27, 2026-12-15): raw responses not committed, synthetic values. Human read before anything is published |

## Decisions added during implementation

D-27 (2026-12-15) is in `requirements.md`: raw ENTSO-E responses are not committed; the committed fixtures are sanitized (see "Components & files"). Tests that need real magnitudes are out of scope for 003. D-28 to D-34 (2026-12-16) record the recorder findings (OQ-1 to OQ-4, OQ-6, OQ-7, OQ-10). D-35 (2026-12-17) records what a backfill does with a pair that has no data. Numbering continues from D-36. The design choices were approved on 2026-12-10, with the
constraints written into "Components & files".

## Implementation notes (T6a, T6b, T7a)

Choices made while writing the code; none changes a decision.

- `writers.py` has its own `BRONZE_SCHEMA` (the columns of spec 002's, same order) instead of importing
  EIA's: `sources/entsoe` imports nothing from `sources/eia`. `string_field` in `arrow.py` replaces the
  four `_string` copies (`ops`, `quarantine`, both writers).
- Bronze `ingested_at` is read from `now()` at each append, as in EIA; silver, quarantine, watermarks
  and `started_at` use the run's single `run_at`. `payload_hash` is the SHA-256 of the decoded body
  (httpx has removed the gzip `Content-Encoding`, D-34), which is the bytes the parser reads.
- `documents.require_utf8` is the public form of the check `parse_root` already made, so that the run
  can refuse a body before bronze (D-22).
- A chunk "has data" for the watermark when a silver row starts in `[chunk.start, min(chunk.end, end))`
  (D-17); a chunk wholly at or after `end` makes no watermark call. The parse step runs `classify`
  and `parse_chunk`, so a body is parsed twice; 1.3 MB for 7 days at most (D-34), accepted for clarity.
- `ops.RunError` gains `detail` (the zone, from configuration) and `StreamCounts` gains `empty_zones`,
  left out of the JSON when empty so that EIA rows are byte-identical (FR-16).
- The run loop ends with the end-of-run step: a backfill logs and records its empty pairs (D-35); a
  regular run raises `NoDataError(pairs)` (T7b), which carries only dataset and zone names and gives
  `RunError.detail`. It sits after the `with httpx.Client()` block inside the same `try`, so it is
  recorded like any failure, with the counts of what was committed, and a technical failure never
  reaches it.
- `_failure_detail` adds the quarantine share (route name and counts) to `RunError.detail` for a `QuarantineShareError`, so that `pipeline_runs.error_summary` names the dataset, zone and share (AC-14, added in PR3).
- `cli.py` has one `_run_ingest_command` for both `ingest` commands (window parsing, exit codes 0, 1
  and 130); each command only says how to call its `run_ingest` and which `error_fields` is safe.

## Related ADRs

0001 (Delta, protocol), 0005 (late and revised data), 0009 (single writer), 0010 (ops in Delta),
0011 (storage URIs), 0012 (logging). No new ADR is proposed. ADR-0005 was rewritten from specs 002
and 003 in PR3 (T9, 2026-12-17), at the human's request; its natural-key example now includes
`resolution`.
