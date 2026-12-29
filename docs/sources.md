# Data sources — discovery notes

> Living document. Findings from manual API checks; refine during spec 001 (T13) and spec 002.
> Status legend: ✅ verified manually · 📄 official documentation · 👁 observation · ❓ to verify

## EIA Open Data API v2 (US — EIA-930 Hourly Electric Grid Monitor)

| Item | Notes |
|---|---|
| Auth | API key as `api_key` query parameter ✅ |
| Endpoint | `https://api.eia.gov/v2/electricity/rto/region-data/data/` ✅ (demand/forecast/net generation/interchange by balancing authority) |
| Other endpoints | `.../rto/fuel-type-data/data/` (generation by fuel type), `.../rto/interchange-data/data/` (BA-to-BA): both routes exist 📄 ([OpenAPI file](https://www.eia.gov/opendata/eia-api-swagger.zip), `paths`) |
| Time format | `period` like `2026-11-20T08` (`YYYY-MM-DD"T"HH24`), with `frequency=hourly` ✅ — UTC 👁 2026-12-03: the [EIA API Dashboard](https://www.eia.gov/opendata/browser/electricity/rto/region-data) (`region-data`, "Frequency") showed "hourly (UTC)"; no copy was saved |
| `start` / `end` | Both inclusive. 📄 When `start` and `end` are identical, the API returns all data inclusive of those bounds ([API documentation](https://www.eia.gov/opendata/documentation.php), "APIv2 Patch Notes", v2.1.11). 👁 2026-12-04: one hourly query with `start=2025-01-01T00` and `end=2025-01-01T02` returned periods 00, 01 and 02. Re-check with a fixture test in spec 002. 👁 2026-12-08: inclusive on all three routes for one window (see "Recorder run (spec 002, T4)"). |
| Values | Returned as **strings** (e.g. `"23260"`) with `value-units` → must cast and validate ✅ |
| Revisions | Values are revised after publication → reprocessing window (ADR-0005) |

### Findings that shape the design
1. **Max 5,000 rows per JSON response.** `response.total` gives the number of matching rows. A `warnings` entry ("incomplete return") comes on every paged response, the last page included, so it does not show that rows are missing: completeness is decided by comparing the collected row count with `total`. ✅
   → Ingestion must **paginate with `offset`/`length`** until `total` is reached, and/or split the time window into chunks. (Spec 002.)
   → `length` is the number of rows to return (max 5,000 in JSON), `offset` the number of rows to skip 📄 ([API documentation](https://www.eia.gov/opendata/documentation.php), "Pagination"; [FAQ](https://www.eia.gov/opendata/faqs.php), "The Data is Wrong"). Always send an explicit `sort`.
   → 👁 2026-12-08: observed with `length=10` (see "Recorder run (spec 002, T4)").
2. **Several series types share the same endpoint**, identified by `type`: `D` (demand), `DF` (day-ahead demand forecast), `NG` (net generation), `TI` (total interchange). ✅
   → Always request/filter explicitly by `type` (`facets[type][]=...`).
   → **Forecasts (`DF`) have future timestamps** (e.g. `2026-11-20T08` returned on 2026-11-19). Freshness checks and watermarks **must be computed per type**, never from the max timestamp across all types — otherwise forecasts make stale actuals look fresh.
3. **Rate limits:** about 9,000 requests per hour sustained, bursts below 5 per second; on exceeding, the key gets a temporary ban (seconds to minutes, rarely over an hour). 📄 ([FAQ](https://www.eia.gov/opendata/faqs.php), "API Throttles")
4. **Historical coverage:** the API starts at 2019-01-01; earlier data is only in downloadable files. 📄 ([About the EIA-930 data](https://www.eia.gov/electricity/930-content/about.html), introduction)
5. **License/attribution:** public domain; cite "Source: U.S. Energy Information Administration" with the publication date. 📄 ([Copyrights and Reuse](https://www.eia.gov/about/copyrights_reuse.php), "Public domain and use of EIA content")
6. Whether the API's `period` marks the **end** of the hour, as EIA-930 published data does ([About the EIA-930 data](https://www.eia.gov/electricity/930-content/about.html), "Time reporting"). Silver assumes it does (`period_start_utc` = `period` - 1 h, specs/002 D-28).
   → ✅ `region-data`, `D`, CISO, 8 hours: tested on 2026-12-04 (`docs/spikes/002-period-convention.md`).
   → 👁 2026-12-09: `fuel-type-data` agrees with `region-data` `NG` for CISO and ERCO in one window (see "AC-25 on the same fixtures" below).
   → ❓ `interchange-data`: not verified; assumed hour-ending.
7. To verify: whether EIA responses echo `api_key`. 👁 2026-12-04: the 10 responses checked did not contain the key; this is limited to those 10 responses. Check each route before storing raw payloads in bronze ❓ (spec 002)
   → 👁 2026-12-08: checked on all three routes, key not found (see "Recorder run (spec 002, T4)").
8. 👁 2026-12-03: data routes (`region-data`, `retail-sales`) returned HTTP 503 with a valid key; metadata routes return 200. Cause not established; email to EIA support pending.
9. 👁 2026-12-04: a `region-data` request with `frequency=daily` returned HTTP 400, stating that the only valid frequencies are `hourly` and `local-hourly`.
10. 👁 2026-12-04: `frequency=local-hourly` on `region-data` returned HTTP 500 once, with the same filters; not retried. Not used by the pipeline.
11. 👁 2026-12-04: `frequency=hourly` on `region-data` returns rows newest first, with no timezone field.
    → 👁 2026-12-08: an explicit ascending `sort` was applied in one window (see "Recorder run (spec 002, T4)").
12. 👁 2026-12-04: `fuel-type-data` and `interchange-data` returned HTTP 200 with `frequency=hourly`. Facets and pagination: 👁 2026-12-08, see "Recorder run (spec 002, T4)".

### Recorder run (spec 002, T4)

👁 2026-12-08: `tests/tools/record_eia_fixtures.py`, run in Git Bash on Windows. Window labels
`2025-01-15T19` to `2025-01-15T21`, respondents CISO and ERCO, 14 responses, fixtures in
`tests/fixtures/eia/` (28 files, about 61 KB of content).
**These observations hold for this window and these respondents only.**

| Route | Key echoed (raw, URL-encoded, base64) | Labels requested → returned | Rows CISO / ERCO | Pagination (`length=10`) |
|---|---|---|---|---|
| `region-data` (`D`, `NG`) | not found | 19..21 → 19..21 | 6 / 6 | not tested by this run |
| `region-data` (`DF`) | not found | 19..21 → 19..21 | 3 / 3 | not tested by this run |
| `fuel-type-data` | not found | 19..21 → 19..21 | 24 / 27 | 6 pages, 51 rows, 51 distinct, same rows as the single page |
| `interchange-data` (`fromba`) | not found | 19..21 → 19..21 | 33 / 6 | 4 pages, 39 rows, 39 distinct, same rows as the single page |

- **Key echo:** not found in any of the 14 responses; a search of the written files for the raw
  key found nothing, and the gitleaks pre-commit hook passed on the staged fixtures. Responses
  repeat the request parameters in a top-level `request` object, without `api_key`.
- **`start` / `end`:** both inclusive on each route, and no label outside them was returned.
- **Pagination:** `offset` / `length` returned every row once on `fuel-type-data` and
  `interchange-data`, with the same `total` on every page.
- **Incomplete-return warning:** every paged response, the last page included, has a top-level
  `warnings` entry `incomplete return`; its text mentions the 5,000-row limit although `length`
  was 10. The warning alone does not mean that rows are missing: compare the row count with
  `total`.
- **Envelope and rows:** `response.total` is a JSON string and the rows are in `response.data`.
  `value` is a string and `value-units` is `megawatthours`. `fuel-type-data` rows carry
  `fueltype`; `interchange-data` rows carry `fromba` and `toba`.
- **Filters:** `facets[respondent][]`, `facets[type][]` and `facets[fromba][]` returned only the
  requested values. CISO and ERCO are accepted as `fromba` values. No `fueltype` or `toba`
  filter was sent.
- **Sort:** rows came back ascending by `period`, then by the two facet columns, as requested.

Still open:
- ❓ Whether `fromba` is the reporting balancing authority.
- ❓ Whether a positive interchange value means export.
- ❓ Whether the sort order stays stable beyond this window.

**AC-25 on the same fixtures** (👁 2026-12-09, `region-data` `NG` against the sum of all
`fuel-type-data` fuel types, same respondent; MWh; label hour on 2025-01-15):

| Respondent | Label | NG | Sum at L-1h | Sum at L | Sum at L+1h | NG - sum at L |
|---|---|---|---|---|---|---|
| CISO | 19 | 25278 | not recorded | 25279 | 24547 | -1 |
| CISO | 20 | 24547 | 25279 | 24547 | 23794 | 0 |
| CISO | 21 | 23795 | 24547 | 23794 | not recorded | +1 |
| ERCO | 19 | 51453 | not recorded | 51452 | 50240 | +1 |
| ERCO | 20 | 50240 | 51452 | 50240 | 49413 | 0 |
| ERCO | 21 | 49414 | 50240 | 49413 | not recorded | +1 |

- Every fuel-type value is an integer number of MWh and none is null (CISO 8 fuel types,
  ERCO 9). NG is published as its own integer. The two are rounded independently, so the
  difference at L is 0 or ±1 MWh, not always 0. Rounding is the explanation that fits the
  numbers; EIA's rounding method was not looked up.
- Neighbour hours differ from NG by about 700 to 1,200 MWh (smallest: 731, CISO 19 against L+1h;
  largest: 1,213, ERCO 19 against L+1h), far outside the rounding. So the fixtures support the hour-ending
  label for `fuel-type-data` (D-28, D-36) for these two respondents and this window.
- Only label 20 has both neighbours: the window holds labels 19 to 21, so L-1h is missing for
  19 and L+1h for 21. The test checks every neighbour that exists.

### Real run (spec 002, T10), 2026-12-10

👁 **Observed for this run and these respondents (CISO and ERCO) only.**

- **Missing interchange hours:** CISO has missing hours for some neighbour pairs: 1,045 rows over
  96 h, not a multiple of 96. The rows are absent, not null. ERCO has 192 rows, 2 neighbours x 96 h.
- **Fuel-type mix differs by date:** 9 fuels for CISO and 8 for ERCO in December 2026, against 8 and
  9 in the January 2025 fixtures.
- **Publication lag** at 2026-12-10T11Z, from the latest `period_start_utc` in silver:

  | Route | Latest hour, CISO / ERCO | Lag |
  |---|---|---|
  | `region-data` | not recorded | about 1 h |
  | `fuel-type-data` | 2026-12-09T06 / 2026-12-09T04 | about 1.2 days |
  | `interchange-data` | 2026-12-08T07 / 2026-12-08T05 | about 2.2 days |

  Interchange is within about 18 h of the 72 h re-pull (OQ-20 in specs/002).
- **Rerun** of the same regular run: 0 rows inserted, 0 updated, no new commits on silver,
  quarantine or watermarks.
- **Watermarks:** after the regular run all six were at 2026-12-10T10 (`covered_through` = run
  hour - 1 h), and they were unchanged after the rerun.
- **Key:** the search for it over all run logs and reports returned exit 1 (not found), and the
  report's check of bronze returned `False`.

## ENTSO-E Transparency Platform (Europe)

| Item | Notes |
|---|---|
| Auth | `securityToken` query parameter ✅ |
| Base URL | `https://web-api.tp.entsoe.eu/api` ✅ |
| Verified request | Actual total load: `documentType=A65&processType=A16&outBiddingZone_Domain=10YNL----------L&periodStart=YYYYMMDDHHMM&periodEnd=YYYYMMDDHHMM` ✅ |
| Other documents | Generation per type (`A75`), prices (`A44`; day-ahead with `contract_MarketAgreement.type=A01`), physical flows (`A11`) 📄 (codes: [Code List v36](https://eepublicdownloads.entsoe.eu/clean-documents/EDI/Library/Core/entso-e-code-list-v36r0.pdf), "StandardDocumentTypeList"; usage: [API collection](https://documenter.getpostman.com/view/7009892/2s93JtP3F6), 16.1.B&C, 12.1.D, 12.1.G; its publisher is not verified) |
| Format | **XML**, IEC 62325 schemas, e.g. `GL_MarketDocument` in namespace `urn:iec62325.351:tc57wg16:451-6:generationloaddocument:3:0` ✅ |
| Time | `periodStart`/`periodEnd` in UTC, format `YYYYMMDDHHMM` ✅ |

### Findings that shape the design
1. **Namespaced XML.** The parser must handle namespaces explicitly (namespace differs per document type — generation/load vs. market/price documents). ✅
2. **Each `TimeSeries` carries its own `Period` with a `resolution`** (e.g. `PT15M`, `PT60M`) and `Point`s indexed by `position`. Timestamps must be computed as `period_start + (position - 1) × resolution`. 👁 verified 2026-12-16 on 14 real responses (spec 003 T4, "ENTSO-E recorder run"): all UTC, also on the 25-hour day.
3. **Curve type `A03`:** blocks have variable size 📄 ([Code List v36](https://eepublicdownloads.entsoe.eu/clean-documents/EDI/Library/Core/entso-e-code-list-v36r0.pdf), "StandardCurveTypeList"). Inference: points may be omitted: not stated in the sources read; the `A44` example in the [API collection](https://documenter.getpostman.com/view/7009892/2s93JtP3F6) has no position 14. Inference: each value lasts until the next block starts → must forward-fill. 👁 confirmed 2026-12-16: every `TimeSeries` of the three datasets is `A03` and omits repeated points (spec 003 T4). `A03` is the API default (API collection, `curveType`).
4. **Rate limit:** 400 requests per minute per user account (API token), not per IP. A token over 400 per minute may be banned temporarily, about 10 minutes; distributed systems using one token share the limit. 📄 ([API Rate Limit Part 1](https://transparencyplatform.zendesk.com/hc/en-us/articles/12783148966036-API-Rate-Limit-Part-1), newer article; read by the human (pasted text), 2026-12-04)
   → **Conflict recorded:** [Query Response](https://transparencyplatform.zendesk.com/hc/en-us/articles/15727773247124) (older article; read by the human (pasted text), 2026-12-04) gives HTTP 429 with "400 per minute from each unique IP". Plan rule: stay under 400 per minute **per token and per IP**.
   → Do not adopt the article's suggestion of 6 to 7 requests per second: that is 360 to 420 per minute, which can exceed the limit. Our target is about 1 to 2 requests per second, with retry and backoff.
5. **Error responses, `Acknowledgement_MarketDocument`:** HTTP 200 with reason 999 = no matching data found; HTTP 400 with reason 999 = invalid query attributes or parameters; HTTP 401 = missing or invalid security token; HTTP 429 = rate limit (see item 4). 📄 ([Query Response](https://transparencyplatform.zendesk.com/hc/en-us/articles/15727773247124); read by the human (pasted text), 2026-12-04)
   → Same source: all times in responses are UTC. For daily-type documents, such as energy prices (12.1.D), the response covers whole days. 👁 2026-12-16: both confirmed (`A44` covers whole local days; `A65` and `A75` are clipped). Wrong parameters are not always 400: an unknown EIC code gave HTTP 200 + 999 (spec 003 T4).
6. **License/attribution (partial):** name the ENTSO-E Transparency Platform as the source 📄 ([Terms of Use, 2018](https://eepublicdownloads.entsoe.eu/clean-documents/mc-documents/transparency-platform/ENTSOE_Transparency_Terms_Conditions.pdf), section 5). The current terms and the list of freely re-usable data were not read ❓ (spec 003)
7. 👁 2026-12-03: `check-credentials` returned OK with the 30 s timeout (11:56:43Z, 11:57:53Z, 13:04:34Z). With the earlier 10 s timeout, two of four runs timed out.
8. **Request parameters (note for spec 003):** `periodStart` and `periodEnd` use `yyyyMMddHHmm` in UTC; `curveType` defaults to `A03`, and `A01` is the fixed-block variant; a time interval is mandatory; parameter names are case-sensitive. Source: two Postman examples, read by the human (pasted text).
9. **Range limit: one year per request** for generation (`A75`), load (`A65`) and day-ahead prices (`A44`). ❓ **Secondary source only:** the apis.io rate-limit profile; the human did not read it in ENTSO-E's official documentation, and the recorder did not test it (the longest request was 7 days). Risk is low: the pipeline never asks for more than 7 days at a time (chunks of at most 7 days, specs/003 D-26 and FR-5). If a later backfill tool uses longer ranges, check the official page first.
10. **Python XML parsing (specs/003, OQ-12): closed as moot.** The parser is the standard library `xml.etree.ElementTree`. The Python documentation page on XML security was never read (❓, and it no longer needs to be): the pipeline refuses any body that contains `<!DOCTYPE` before it is parsed, so no entity or DTD is ever defined, and ENTSO-E sends none (none of the 16 recorded bodies holds one, D-31). The local probes of 2026-12-10 (billion laughs, external entity, external DTD) are now tests that assert the refusal: `tests/unit/test_entsoe_documents.py::test_a_doctype_is_refused_before_parsing` and `test_a_doctype_hidden_behind_an_acknowledgement_root_is_refused`. `defusedxml` is not added.

### ENTSO-E recorder run (spec 003, T4)

👁 **Observed on 2026-12-16 (about 20:05 to 20:08 UTC)** with the real token, for DE-LU, FR and ES and the
dates named below. The recorder made 17 requests and exited 2: every file was written and one
deliberate case came back differently (below). The raw bodies stay in the git-ignored
`tests/fixtures/entsoe-raw/`; the 32 files of `tests/fixtures/entsoe/` are sanitized
(`<quantity>` and `<price.amount>` are synthetic, D-27), so everything here is structure, codes,
resolutions, curve types, roots, statuses and counts. No measured value is quoted. The recorder's
check found the token in none of the 17 responses or 32 saved files, and gitleaks passed on the
sanitized files. Decisions: `specs/003-entsoe-ingestion/requirements.md`, D-28 to D-34.

| OQ | Answer | Evidence (case in `tests/fixtures/entsoe/`) |
|---|---|---|
| OQ-1 | **The three EIC codes and all three parameter sets return data.** DE-LU `10Y1001A1001A82H`, FR `10YFR-RTE------C`, ES `10YES-REE------0`, each also named back in the response's domain elements. `A65`: `processType=A16` and `outBiddingZone_Domain`. `A75`: `processType=A16` and `in_Domain` alone: the response holds the zone's generation series (`inBiddingZone_Domain.mRID`) **and** its consumption series (`outBiddingZone_Domain.mRID`, for example pumped storage). `A44`: `in_Domain` and `out_Domain` with the same code and `contract_MarketAgreement.type=A01`, no `processType`. Base URL accepted. **No provisional value needed correcting.** A wrong code is not an error (see "Deliberate cases") | `actual_load_{de_lu,fr,es}`, `generation_by_type_{de_lu,fr,es}`, `day_ahead_price_{de_lu,fr,es}` |
| OQ-2 | **Every dataset and zone is `PT15M`** in December 2026. Curve type is **`A03` in every `TimeSeries`**; `A01` never appeared. `A03` series omit repeated points in all three datasets (per-series point counts below the `Period` length; some series publish one point for the whole day). A series can end early: the FR `B05` series in the out domain ends at 17:15 UTC and the in-domain `B05` series starts there. `A44` was not always 15-minute: for DE-LU, 2025-09-30 has one `PT60M` series (24 positions) next to `PT15M` ones, and from 2025-10-01 all series are `PT15M`. So **one document can mix resolutions** (5 `PT15M` and 1 `PT60M` Periods in that case). The unsaved 7-day `A75` probe had 19 `Period`s in 17 series: a `TimeSeries` can hold more than one `Period` | all data cases, `mtu_change_candidate_day_ahead_price_de_lu` |
| OQ-3 | **No data = HTTP 200**, `Content-Type: text/xml`, no compression, root `Acknowledgement_MarketDocument` (namespace `urn:iec62325.351:tc57wg16:451-1:acknowledgementdocument:7:0`), one `Reason` with `code` 999 and a `text` of the form "No matching data found for Data item &lt;item&gt; (&lt;domain&gt;) and interval &lt;start&gt;/&lt;end&gt;." Header elements: `mRID`, `createdDateTime`, sender and receiver, `received_MarketDocument.createdDateTime`, `Reason`. **An invalid parameter came back the same way**: see "Deliberate cases" | `no_data_actual_load_de_lu_2017`, `bad_request_actual_load_invalid_domain` |
| OQ-4 | **No response echoes the token**, acknowledgements included (raw, URL-encoded and base64 forms searched in 17 responses and 32 files). None of the 16 saved bodies holds a `DOCTYPE` | every case; recorder line |
| OQ-6 | **No paging**: every request, the 7-day `A75` probe included, was one document. Data responses are `gzip` (for example 197,666 bytes decoded, 13,031 on the wire); acknowledgements are not compressed. The 7-day `A75` probe for DE-LU: 1,324,196 bytes decoded, 91,450 on the wire, 17 `TimeSeries`, 9,894 points (not saved). Limits are D-26 | `*.meta.json` (`content_encoding`), recorder lines |
| OQ-7 | **Every timestamp is UTC**, written `YYYY-MM-DDTHH:MMZ` (no seconds). On the 2026-10-25 clock change the local day is 25 hours: one `PT15M` `Period` of **100** positions from 22:00Z to 23:00Z next day, in `A65`, `A75` and `A44`. **`periodEnd` is exclusive** and **`A65` and `A75` responses are clipped to the requested period** (document interval = request). **`A44` responses cover whole local delivery days that overlap the request**: a request from 2026-12-15T00:00Z to 2026-12-16T00:00Z returned 2026-12-14T23:00Z to 2026-12-16T23:00Z (two days, the second only overlapping by one hour). **Future hours do come back**: asked on 2026-12-16 for 12-16 to 12-18, DE-LU returned the delivery day of 12-17 (to 12-17T23:00Z) and nothing for 12-18 | `dst_*`, `day_ahead_price_de_lu`, `day_ahead_price_de_lu_with_tomorrow`, `actual_load_*` |
| OQ-10 | **`A65`**: one series, nothing to discriminate (`businessType` A04, `objectAggregation` A01). **`A75`**: the series is the production type (`MktPSRType/psrType`) **and the domain direction**: `inBiddingZone_Domain.mRID` is generation, `outBiddingZone_Domain.mRID` is consumption, and the same type appears in both (`B10` in DE-LU, FR and ES; `B25` in FR and ES; `B05` in FR), so a direction column is needed. **`A44`**: DE-LU has **two series per delivery day**, told apart only by `classificationSequence_AttributeInstanceComponent.position` (1 and 2); FR and ES have none. `auction.type` (A01), `businessType` (A62), `contract_MarketAgreement.type` (A01), currency (EUR) and price unit (MWH) never varied. `TimeSeries/mRID` is a running number per document (1, 2, 3, ...), not an identity. Element names: `quantity_Measure_Unit.name` (`MAW`) for `A65` and `A75`; `currency_Unit.name` and `price_Measure_Unit.name` for `A44`; `Point` holds `position` and `quantity` or `price.amount`. Keys: D-33 | `generation_by_type_*`, `day_ahead_price_de_lu`, `day_ahead_price_fr` |
| OQ-8 (part) | Every data document has `revisionNumber` 1. Publication lag was not measured here (real run, AC-28) | headers |
| OQ-13 | Licence and attribution (below) | — |

**Why does `day_ahead_price_de_lu` have 382 values for one day?** It is not one day and not
382 intervals. The request (2026-12-15) returned **two delivery days** (see OQ-7), and DE-LU has
**two sequences** per day (OQ-10): 2 days x 2 sequences = **4 `TimeSeries`**, each with one
`PT15M` `Period` of 96 positions. They publish 96 + 95 + 95 + 96 = **382 `Point`s**; the two missing
positions are omitted by curve type `A03` (a point repeating the one before is not sent), and
expand to 4 x 96 = **384 intervals**. Several resolutions are not involved in this file. The two
sequences are different series: in the raw responses they agree at none of 192 intervals on an
ordinary day (and at 1 of 100 on the clock-change day). What sequence 1 and 2 mean (two auctions?)
is not stated in the responses and is not decided here: silver keeps both, and the gold spec must
choose.

**Deliberate cases.**
- `no_data_actual_load_de_lu_2017` (DE-LU, 2017-01-01): **as expected**: HTTP 200 + root
  `Acknowledgement_MarketDocument` + code 999.
- `bad_request_actual_load_invalid_domain` (`outBiddingZone_Domain=NOT-AN-EIC`): **not as
  expected**. HTTP 400 was expected; the answer was **HTTP 200**, the same acknowledgement shape,
  code 999, and a `text` of the same form naming the unknown code in place of a real one.
  Consequences (D-30): (1) the three-part no-data test of FR-10 (HTTP 200, root, code 999) classifies a
  wrong code as no data, so a typo in an EIC code looks like a gap; the guard is the end-of-run
  check of D-17 / D-23, which only a regular run has, so **a backfill with a wrong code succeeds
  and writes nothing**. (2) **HTTP 400 with code 999 was not observed.** The rule "400 is never no
  data" (FR-10, AC-40) stays as a defensive rule, tested on a hand-written body; what produces a 400
  is not known (not tried: a malformed `periodStart`, a missing `documentType`). (3) The wording
  "HTTP 400 + 999 means wrong parameters" of finding 5 holds at most for other kinds of wrong
  parameter.

**OQ-13 (licence), fixtures decided 2026-12-15 (specs/003 D-27); publication still open.** The free
re-use status of A75, A65 and A44 is not confirmed from the official list of data available for free
re-use (a secondary source says the 12.1.D day-ahead prices are not on it). So, conservatively, raw
responses are not committed: the recorder writes them to the git-ignored `tests/fixtures/entsoe-raw/`,
and `tests/tools/sanitize_entsoe_fixtures.py` makes the committed `tests/fixtures/entsoe/` with
every `<quantity>` and `<price.amount>` replaced by a synthetic value in the same format. Structure,
timestamps, resolutions, curve types, positions, domains and header elements are as received.
Before anything is published (the public dashboard), read and cite here ENTSO-E's current terms of
use and its list, check the three datasets, and record the attribution that results. The 2018 terms
in finding 6 above are not enough.

## ENTSO-E real run (spec 003)

**Status: run on 2026-12-17 (AC-28 passed).** Three runs against the real ENTSO-E API into a throwaway local lake outside the repo; the table at the end of this section holds counts, codes and times only (no raw values, licence D-27; no URLs; no token). Step 4 (token absent) was not part of this run. Use a throwaway storage root (a local path or Azurite), not a shared one, and do not paste the token, a URL with a token, or raw bodies here; this file holds counts, codes and times only.

**Commands** (the token is in the environment, never on the command line):

```bash
export GRIDCARBON_STORAGE_URI=<throwaway root>
uv run gridcarbon check-credentials                      # one request per source
# 1. backfill of one recent day (UTC, exact hours, [start, end); end not after the current hour)
uv run gridcarbon ingest entsoe --start <day>T00:00Z --end <day+1>T00:00Z
# 2. regular run, at least one hour later
uv run gridcarbon ingest entsoe
# 3. the same regular run again, within the same hour
uv run gridcarbon ingest entsoe
# 4. token absent (unset the variable in that shell only)
uv run gridcarbon ingest entsoe
```

**Questions to answer**

| # | Question | How to find out |
|---|---|---|
| 1 | Exit code of each of the four runs. Expected: 0, 0, 0, 1 (step 4 names `ENTSOE_API_TOKEN` and makes no request). If a regular run exits 1 with "no data for ...", which pair and which dataset? A pair with no data over its whole window is also what a wrong EIC code looks like (D-30). | Shell exit code; stderr; `ops/pipeline_runs` (`status`, `error_summary`, `route_counts`) |
| 2 | Rows in silver per dataset and zone, and for `generation_by_type` per `direction`, for `day_ahead_price` per `sequence` (DE-LU: 1 and 2; FR, ES: none) and for every table per `resolution`. Does any hour exist in more than one resolution (D-9, D-20)? | Read the silver tables (delta-rs or DuckDB `delta_scan`), group by the key columns |
| 3 | Watermarks after each run: `covered_through` per (dataset, zone). Expected: run `end` minus 1 hour for all nine after step 2; `A44` not beyond it although its rows reach `end` plus 48 hours (D-16). | Read `ops/watermarks` |
| 4 | Rerun (step 3): `inserted` and `updated` per dataset equal 0, and silver, quarantine and watermarks have no new commit (NFR-7). Bronze and `pipeline_runs` do grow. | `route_counts` of the run; table versions before and after |
| 5 | Quarantine: any rows, and the share per chunk (limit 5%, D-5). Any `empty_zones` in a backfill (D-35)? | Quarantine tables; `route_counts` |
| 6 | Publication lag per dataset and zone: run time minus the latest `period_start_utc` that is not in the future. Does it fit inside the 72 h re-pull (002 OQ-20, ADR-0005)? Does `A44` already hold tomorrow's delivery day, and at what hour of the day did it appear? | Silver, per pair, at the run time of step 2 |
| 7 | Revisions (OQ-8): is `revision_count` above 0 for any row after step 3 or after a run on a later day? Is `revisionNumber` still 1 in the raw bodies? | Silver; bronze payload header (do not paste bodies) |
| 8 | Requests per run, run time and the largest response (1.3 MB per 7-day `A75` chunk was recorded, D-34). Any HTTP 429 or retry in the logs? | Log lines (`run_id`, counts); never log URLs |
| 9 | Token search: the token (raw, URL-encoded, base64) is in no log, no bronze payload, no table and no `error_summary`. | The same search as spec 002 T10 (script or `grep` over the saved logs and a read of the bronze table); record the exit codes |

**Results** (2026-12-17, code at commit `fb937da`, local `file:///` lake in a throwaway folder outside the repo, started empty; Windows):

| Item | Result |
|---|---|
| Date and time (UTC), storage, code version | Run 1 started 16:29:46Z, run 3 ended 16:45:31Z, 2026-12-17; local lake, empty at the start; commit `fb937da` |
| Exit codes (steps 1 to 3) | 0, 0, 0. Run 1: backfill `2026-12-15T00:00Z` to `2026-12-16T00:00Z` (effective window 12-12 to 12-16: the day + 72 h), 185 s. Run 2: regular, window `12-14T16:00Z` to `12-17T16:00Z`, 162 s. Run 3: the same regular run, same UTC hour, 157 s. Step 4 not run. A first attempt at run 2 was interrupted by the operator (see "Anything unexpected") |
| Silver rows per dataset, zone, direction, sequence, resolution (after run 3) | All rows are `PT15M`; no hour exists in more than one resolution; no duplicate key. `actual_load`: DE-LU 540, FR 544, ES 544 (1,628). `generation_by_type`: DE-LU 9,234 (16 psr types; generation 8,690, consumption 544), FR 8,160 (13; 6,725 / 1,435), ES 12,506 (21; 11,419 / 1,087) (29,900). `day_ahead_price`: DE-LU 1,344 (sequence 1: 672, sequence 2: 672), FR 672 and ES 672 (no sequence), 2,688 in all, from `2026-12-11T23:00Z` (local day 12-12) to `2026-12-18T22:45Z` (local day 12-18). After run 1 alone: load 384 per zone (4 days x 96); `generation_by_type` 6,528 / 5,760 / 8,832 (DE-LU / FR / ES); `day_ahead_price` 960 (DE-LU) / 480 / 480 |
| Watermarks after run 1, run 2 and run 3 | 9 rows (3 routes x DE-LU, FR, ES) each time. After run 1: all `2026-12-15T23:00Z` (end minus 1 h). After runs 2 and 3: all `2026-12-17T15:00Z` (end minus 1 h); `day_ahead_price` is not beyond it although its rows reach `2026-12-18T22:45Z` (D-16). Table version: 9 after run 1, 18 after runs 2 and 3 (no commit in run 3) |
| Rerun counts and new commits | Run 3: inserted 0 in all nine chunks; updated 0 for `generation_by_type` and `day_ahead_price`, 4 for `actual_load` DE-LU (ENTSO-E revision, see "Revisions"). Silver versions after run 1 / 2 / 3: load 3 / 6 / 7, generation 3 / 7 / 7, price 3 / 6 / 6, so run 3 added a version only to `actual_load`; watermarks 9 / 18 / 18; quarantine absent. Bronze grew in run 3 (load 9 to 12, generation 8 to 11, price 6 to 9); `pipeline_runs` 5 to 7 |
| Quarantine | 0 rows in every run (no quarantine table was created); `empty_zones` none; `error_summary` empty in the three runs |
| Publication lag per dataset and zone | At run 2 (16:37Z to 16:40Z), latest `period_start_utc` not in the future: `actual_load` DE-LU 14:45Z (about 1 h 55 min), FR and ES 15:45Z (about 55 min); `generation_by_type` 15:45Z in all three zones (about 55 min). All fit inside the 72 h re-pull. `day_ahead_price` already held tomorrow's delivery day (local 12-18: 384 rows; DE-LU 192, FR 96, ES 96) when first seen at 16:37Z; the hour it appears was not measured (no earlier run) |
| Revisions | `revisionNumber` is 1 in all 64 documents of the 32 bronze rows. Silver `revision_count` is 1 on 4 `actual_load` DE-LU rows (12-17 13:15Z, 13:30Z, 14:00Z, 14:45Z; updated in run 3) and on 1 `generation_by_type` DE-LU row (B04 generation, 12-17 15:15Z; updated in run 2). All are values published within the last 3 hours before the run and corrected within minutes; no other row changed |
| Requests, duration, retries | 9 requests per run (3 datasets x 3 zones, 1 page each). 185 s, 162 s, 157 s (about 17 to 20 s per request). No HTTP 429 and no retry line in any log. Largest bronze row about 0.76 MB |
| Token search | Token (raw, URL-encoded, base64) absent from: every run log and stdout capture and report file (17 files, checked after each run before reading), every lake file (raw, URL-encoded and base64 searches) and all columns of the 32 bronze rows (decoded). Exit code of each search: 1 (absent). No token in any `error_summary` |
| Anything unexpected | (1) The first attempt at run 2 was killed by the operator's own 110 s timeout after 5 of 9 chunks (exit 124 is that timeout, not a pipeline failure). Its `pipeline_runs` row stays `running` with no `finished_at` (nothing closes stale runs); the 5 chunks it had committed advanced their watermarks; run 2 was then run again in full, so run 2 shows inserted 0 for load and for `generation_by_type` DE-LU and FR (the killed attempt had inserted them) and the rerun converged to the same state. (2) `rows_fetched` is below `inserted` for ES `generation_by_type` (2,987 to 8,832 in run 1), for ES and FR `day_ahead_price` and by 1 for one ES `actual_load` chunk; final counts equal the window sizes. Expected, not a defect: curve type A03 omits points whose value repeats the previous one, and the parser forward-fills those intervals (D-21), so inserted rows (intervals) can exceed `rows_fetched` (published points). Example: the ES `actual_load` chunk in run 1, 383 points to 384 intervals (one omitted repeat). (3) Run 3 was not an exact no-op: 4 DE-LU `actual_load` rows were revised by ENTSO-E between 16:40Z and 16:43Z (legitimate update, `revision_count` 1) |

### Publication lag seen in the local demo (spec 006), 2026-12-29

👁 **Observed** (times and counts only). `A65` for DE-LU ended at `2026-12-28T03:30Z` in the document's own period, in three requests between 02:08Z and 02:39Z (HTTP 200; 486, 486 and 198 points; nothing quarantined), about **23 h** behind, while FR and ES reached the current hour. A source publication lag, not an ingestion fault (006 OQ-11). At `12:06Z` the same request ended at `2026-12-29T03:30Z`: the missing day had arrived, and the series was again about 9 h behind. EIA interchange lag at 12:13Z: CISO 53.2 h, ERCO 55.2 h.

## Open-Meteo (weather)

| Item | Notes |
|---|---|
| Auth | None for non-commercial use; `apikey` is "Only required to commercial use to access reserved API resources for customers" 📄 ([docs](https://open-meteo.com/en/docs), `apikey`) |
| Endpoints | Forecast `/v1/forecast` and historical archive `/v1/archive` (from 1940) 📄 ([forecast docs](https://open-meteo.com/en/docs), [historical docs](https://open-meteo.com/en/docs/historical-weather-api)) |
| Rate limits / license | Free API is non-commercial only: less than 600 calls per minute, 5,000 per hour and 10,000 per day; data under CC BY 4.0 (attribution required) 📄 ([terms](https://open-meteo.com/en/terms), "Non-Commercial Use"; [licence](https://open-meteo.com/en/licence)) |

### Open-Meteo recorder run (spec 004, T4)

👁 2026-12-21, about 12:40Z: `tests/tools/record_openmeteo_fixtures.py` on Linux, one attempt per
request, 1 request per second, 30 responses (26 HTTP 200, 4 HTTP 400), 60 files, about 94 KB, in
`tests/fixtures/openmeteo/`. A first run of 25 cases, a minute earlier, showed that the host accepts
dates from 2016; its files were replaced by this run, which adds the 2016 probes. All fixtures named
below are in that folder. **These observations hold for these points, windows and this day only.**

**Attribution.** The fixtures are [Open-Meteo](https://open-meteo.com/) data, licensed
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The response bodies are committed as
received (no changes); the `.meta.json` files are ours.

| Question | Answer | Fixture |
|---|---|---|
| OQ-1: does the Forecast API serve `wind_speed_100m`? | Yes, with no `null` in the window, for all five points. The D-17 fallback does not apply | `probe_forecast_wind_100m_ciso.json`, `forecast_*.json` |
| OQ-3: is `end_hour` inclusive? | Yes, on both hosts. `start_hour=2026-12-18T12:00`, `end_hour=2026-12-23T12:00` returned 121 times, both ends included; historical `12-18T00:00` to `12-21T00:00` returned 73 | `forecast_ciso.json`, `historical_ciso.json` (parameters in `.meta.json`) |
| OQ-6: unit strings | `time` `iso8601`; `temperature_2m` `°C`; `wind_speed_10m` and `wind_speed_100m` `m/s`; `shortwave_radiation` `W/m²`; `cloud_cover` `%` | `forecast_fr.json`, `historical_fr.json` |
| OQ-5: how is missing data answered? | A date inside the allowed range without data: HTTP 200, full-length arrays of `null`. One variable without data: only that array is `null`. No shorter array was seen | `probe_historical_2016_*.json`, `probe_historical_2021_ciso.json` |
| OQ-5: error format | HTTP 400, JSON `{"reason": <text>, "error": true}`. A date outside `2016-01-01` to `2027-01-05` (today + 15) and an unknown variable were both answered this way. `reason` quotes the request value | `probe_historical_2015_ciso.json`, `probe_historical_far_future_ciso.json`, `bad_request_unknown_variable.json` |
| OQ-5: latest past hour on the historical host | Not a limit: it returned values up to 48 h **after** the run time, equal to the Forecast host's | `probe_historical_around_now_ciso.json` |
| OQ-4: do the two hosts agree? | Yes: identical values for all five variables and points over the 61 common hours `2026-12-18T12:00` to `12-21T00:00`, and for CISO over 73 hours around the run time. Same grid cell per point | `forecast_*.json`, `historical_*.json`, `probe_historical_around_now_ciso.json` |
| OQ-4: do past hours change between runs? | Not answered by the recorder (both runs within one minute). Answered by the real run below: yes | — |
| OQ-2: earliest date per point | See below. Not pinned to a day | `probe_historical_2015_*`, `_2016_*`, `_2021_*`, `_2022_*` |

**Earliest date (OQ-2).** The host accepts `start_hour` from 2016-01-01, but accepting a date does
not mean it has data. First hour of each probed day (24 hours requested):

| Zone | 2016-01-01 | 2021-01-01 | 2022-01-01 | All five variables first seen |
|---|---|---|---|---|
| CISO, ERCO | all `null` | `wind_speed_100m` all `null`, the other four complete | complete | after 2021-01-01, by 2022-01-01 |
| DE-LU, FR, ES | all `null` | complete | complete | after 2016-01-01, by 2021-01-01 |

Because of D-10, a CISO or ERCO hour without `wind_speed_100m` is skipped as a whole, so a backfill
that reaches such a period stores none of the five variables there, and a chunk made only of such
hours does not advance the watermark.

**Grid cells** (response `latitude`, `longitude`; `forecast_*.json`): CISO 35.376144, -119.011955;
ERCO 31.552895, -97.160286; DE-LU 51.30277, 9.495244; FR 47.889793, 1.8949245; ES 39.893097,
-3.988518.

**Observed values** across all fixtures: temperature -2.8 to 23.8, wind 0.1 to 9.48 (10 m) and
18.54 (100 m), radiation 0 to 619, cloud cover 0 to 100 (integers). All inside the validation
ranges. These are a few December days and first of January probes, not climate extremes.

### Open-Meteo real run (spec 004)

👁 2026-12-21, 13:05Z to 13:07Z, `gridcarbon ingest openmeteo` on Linux, code of spec 004 PR3 (working
tree on top of `28fe6f0`, not yet committed), local lake in a throwaway folder outside the repo,
started empty, no `.env`. 4 runs, 5 requests each (20 in all).

| Run | Window | Exit | Duration | Silver inserted / updated |
|---|---|---|---|---|
| 1. backfill `2026-12-20T00:00Z` to `12-21T00:00Z` | effective `12-17T00` to `12-21T00` | 0 | 5.7 s | 480 / 0 |
| 2. regular | `12-18T13` to `12-21T13`, forecast to `12-23T13` | 0 | 5.6 s | 305 / 0 |
| 3. the same regular run, 1 s after run 2 ended | same | 0 | 5.6 s | 0 / 0 |
| 4. the same again, about 1 minute later | same | 0 | 5.5 s | 0 / 0 |

- **Rows per zone** (CISO, ERCO, DE-LU, FR and ES alike): 96 after run 1; 157 after runs 2 to 4
  (`12-17T00` to `12-23T12`), 785 in all.
- **Watermarks** (all five zones): `2026-12-20T23:00Z` after run 1; `2026-12-21T12:00Z` (end minus
  1 h) after runs 2 to 4, although rows reach `12-23T12`.
- **Skipped hours, quarantine, `empty_zones`:** none. No quarantine table was created.
- **Commits:** runs 3 and 4 added none to silver (version 10) or watermarks (version 10); bronze
  and `pipeline_runs` grew. `revision_count` is 0 on every row.
- **Size:** bronze payloads up to 5.5 kB, about 77 kB for 15 responses. No retry was logged.
- **Two hosts:** the 480 hours of run 1 (Historical Forecast) were identical after run 2 rewrote
  the overlap from the Forecast host (0 rows updated).
- **OQ-4, do past hours change between runs?** Not between runs 2, 3 and 4, which were too close to
  tell. **Yes over 25 minutes:** compared with the recorder's Forecast responses of about 12:40Z,
  12 of 355 past hours differed in run 2 (before `12-21T12`): only `wind_speed_100m`, only CISO and
  ERCO, `12-21T06` to `T11`, by at most 0.59 m/s. 152 of 240 future hours differed, as forecasts do.
  Which model update caused it is not known, nor how long after an hour values keep changing.

## Reference reading for spec 005 (2026-12-23)

**Emission factors** 📄 Lifecycle medians, gCO2eq/kWh, from [IPCC AR5 WG3 Annex III](https://www.ipcc.ch/site/assets/uploads/2018/02/ipcc_wg3_ar5_annex-iii.pdf), Table A.III.2, p. 1335: coal (PC) 820, gas (combined cycle) 490, biomass (dedicated) 230, geothermal 38, hydropower 24, nuclear 12, CSP 27, solar PV utility 48, solar PV rooftop 41, wind onshore 11, wind offshore 12, ocean 17 (pre-commercial). The table has **no** oil, waste, peat, oil shale, coal-derived gas, "other" or storage row. [IPCC SRREN Annex II](https://www.ipcc.ch/site/assets/uploads/2018/03/Annex-II-Methodology-1.pdf), Table A.II.4, p. 982, gives a 50th percentile of 840 for oil (used for `oil`: spec 005 D-13).

**Generation codes** 📄
- EIA: [EIA930_Reference_Tables.xlsx](https://www.eia.gov/electricity/930-content/EIA930_Reference_Tables.xlsx), sheet "Energy Sources" (tables updated 2026-12-22): `BAT`, `COL`, `GEO`, `NG`, `NUC`, `OES`, `OIL`, `OTH`, `PS`, `SNB`, `SUN`, `UES`, `UNK`, `WAT` ("Hydro and pumped storage"), `WNB`, `WND`, and the aggregate `SYS`.
- ENTSO-E: [code list version 96](https://eepublicdownloads.blob.core.windows.net/public-cdn-container/clean-documents/EDI/Library/CodelistV96.zip), `StandardAssetTypeList`: `B01` to `B20` production types and `B25` "Energy storage". The list holds further codes (`B26` upwards) that were not seen in `A75` responses.

**DE-LU day-ahead sequences** (spec 005 D-9)
- ❓ No ENTSO-E statement was found that says which `classificationSequence` position is SDAC. The Transparency help centre refused automated fetches (HTTP 403).
- 👁 In the recorded `A44` response for delivery day 2025-09-30 (`mtu_change_candidate_day_ahead_price_de_lu`; sequence and resolution are not changed by the sanitizer), sequence **1** is `PT60M` and sequence 2 is `PT15M`. From delivery day 2025-10-01 both are `PT15M`.
- 📄 SDAC moved to a 15-minute market time unit for delivery day 2025-10-01 ([SDAC/MCSC, 2025-09-12](https://eepublicdownloads.blob.core.windows.net/public-cdn-container/clean-documents/Network%20codes%20documents/NC%20CACM/SDAC%202025/SDAC-MCSC%20Confirms%20the%20Go-Live%20of%2015-Minute%20MTU%20in%20SDAC%20on%2030%20September.pdf)). Inference: sequence 1, hourly until then, is SDAC.
- Secondary: the `entsoe-py` maintainer states that sequence 1 is the SDAC market ([issue 521](https://github.com/fboerman/entsoe-py/issues/521)).

## Gold real run (spec 005)

👁 2026-12-28, about 15:42Z, Windows 11, code of spec 005 PR3 (working tree on top of `08b440f`,
not yet committed), local lake in a new folder outside the repo, started empty, run from that folder
(so no `.env` was read; keys from the environment). Neither key appears in any log of the run.

**Commands**, each ingest with `--start 2026-12-25T00:00Z --end 2026-12-26T00:00Z`:

| Command | Exit | Duration |
|---|---|---|
| `ingest eia` | 0 | 10.2 s |
| `ingest entsoe` | 0 | 142.9 s |
| `ingest openmeteo` | 0 | 9.4 s |
| `publish gold` | 0 | 9.1 s |
| `publish gold` again | 0 | 8.8 s |

A backfill also re-pulls the 72 hours before its window (002 D-17), so each ingest covered
`12-22T00` to `12-26T00`, four days, not one. Day-ahead prices cover `12-21T23` to `12-26T22`.
Nothing was quarantined.

**Gold rows** (zone-hours, and generation rows):

| Table | CISO | ERCO | DE-LU | FR | ES | All |
|---|---|---|---|---|---|---|
| `fct_zone_hourly` | 96 | 96 | 120 | 120 | 120 | 552 |
| `fct_generation_hourly` | 864 | 768 | 1344 | 1056 | 1728 | 5760 |
| `dim_zone` | 1 | 1 | 1 | 1 | 1 | 5 |

`dim_energy_source`: 19 rows.

**Rerun:** the second publish inserted, updated and deleted 0 rows in every table; all four stayed at
Delta version 1. It added no commit.

**Null hours (OQ-4).**
- Incomplete hours counted in `ops.pipeline_runs` (D-18): **0 in every zone**.
- The requested day, `12-25`: 24 rows per zone, all with generation.
- Hours with `null` generation all the same: none for CISO and ERCO; 24 of 120 (20%) for each EU
  zone. They are hours with a day-ahead price only (`12-21T23`, and 23 hours of `12-26`), in a UTC
  day with no generation series, which D-18 does not count.

| Null share, % of zone-hours | CISO | ERCO | DE-LU | FR | ES |
|---|---|---|---|---|---|
| generation, intensity, renewable share, coverage | 0 | 0 | 20 | 20 | 20 |
| demand | 0 | 0 | 20 | 20 | 20 |
| price | 100 | 100 | 0 | 0 | 0 |
| weather | 0 | 0 | 20 | 20 | 20 |
| score | 24 | 24 | 39.2 | 39.2 | 39.2 |

The score is `null` for the first 23 hours of a lake (fewer than 24 values), and for EU also without
generation. Weather is `null` where none was ingested (outside the backfill), not because of D-23.

This answers OQ-4 for this run only: one run, data 3 to 6 days old. It says nothing about the most
recent hours, where publication lag is what would make hours `null`.

**Factor coverage (OQ-5)**, `factor_coverage_pct`, over the 96 hours of each zone with a value. US
zones only: coverage of the EU zones derives from ENTSO-E values, which are not published here
(003 D-27). Their counts and null shares are in the tables above.

| | CISO | ERCO |
|---|---|---|
| minimum | 72.02 | 99.99 |
| median | 93.56 | 100.00 |
| maximum | 100.00 | 100.00 |
| hours below 99 | 60 | 0 |
| hours below 90 | 39 | 0 |

Decided 2026-12-28 (spec 005 D-25): the intensity is kept and the coverage published, with no
threshold.

- CISO's low hours are those with a large `other` (EIA `OTH`) value, up to 6651 MWh and above 0 in
  61 of 96 hours. Coverage is lowest from 00 to 06 UTC (late afternoon and evening Pacific) and 100%
  from 16 to 23 UTC. That fits battery discharge reported as `OTH`, as CISO is listed as not yet
  reporting the new storage sources. **This is an inference, not verified.** If true, D-14 does not
  take that discharge out of CISO's total.

**Ranges** (EIA and Open-Meteo derived; ENTSO-E derived values are not published here, 003 D-27):

| | CISO | ERCO |
|---|---|---|
| generation, MWh | 16230 to 29988 | 44603 to 65319 |
| demand, MWh | 21672 to 30761 | 43957 to 63819 |
| carbon intensity, g/kWh | 101.1 to 332.6 | 145.3 to 456.7 |
| renewable share, % | 18.0 to 77.1 | 9.5 to 70.3 |

| Weather | CISO | ERCO | DE-LU | FR | ES |
|---|---|---|---|---|---|
| `temperature_2m` | -2.2 to 16.3 | -1.9 to 21.2 | 2.4 to 10.5 | 3.7 to 10.3 | 0.8 to 13.7 |
| `wind_speed_10m` | 0.4 to 2.7 | 0.5 to 8.0 | 0.1 to 4.6 | 1.2 to 5.6 | 0.4 to 6.2 |
| `wind_speed_100m` | 0.1 to 5.5 | 1.3 to 14.3 | 0.3 to 10.4 | 1.7 to 11.0 | 0.1 to 13.0 |
| `shortwave_radiation` | 0 to 556 | 0 to 637 | 0 to 183 | 0 to 240.8 | 0 to 451 |
| `cloud_cover` | 0 to 100 | 0 to 100 | 39 to 100 | 4 to 100 | 0 to 100 |
