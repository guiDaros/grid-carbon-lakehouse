# ADR-0005: Handling late-arriving and revised source data

- **Status:** Accepted
- **Date:** 2026-12-17 (first written 2026-11-16; rewritten from the specs after EIA and ENTSO-E ingestion were built)

"002 D-n" and "003 D-n" are decisions in `specs/002-eia-ingestion/requirements.md` and `specs/003-entsoe-ingestion/requirements.md`. Evidence is in `docs/sources.md`.

## Context
EIA-930 and ENTSO-E revise values after publication, and some values arrive late. A naive append duplicates rows; a naive overwrite loses history. Sources also disagree on time: EIA labels an hour by its end, ENTSO-E publishes at 15, 30 or 60 minutes and can mix them in one document. And "up to which hour do we have the data" is not the same as "the newest timestamp we saw": EIA forecasts have future timestamps, ENTSO-E day-ahead prices reach tomorrow, and an upstream gap leaves holes.

The first version of this ADR (2026-11-16) fixed the broad shape: append-only bronze, a 72-hour re-pull, `MERGE` on a natural key with a value hash. Building two sources showed what that leaves open. This version records what is built and why.

## Decision

**1. Bronze is append-only and written first.** Every HTTP 200 body that holds no echoed secret is stored as received, with ingestion metadata (`ingested_at`, `source`, request window, `payload_hash`), before it is parsed (002 D-31; 003 D-22, FR-6). A body that later fails the chunk, and a no-data acknowledgement, stay in bronze as evidence. Nothing above bronze is the only copy of a fact.

**2. Normalise the period in silver, keep the source's grain.**
- EIA: the API `period` marks the end of the hour. Silver stores `period_start_utc` = `period` minus 1 hour; bronze keeps the raw label (002 D-28).
- ENTSO-E: silver stores `period_start_utc` computed from the `Period` start, the `resolution` and the point `position`, and keeps the native resolution. `resolution` (`PT15M`, `PT30M`, `PT60M`) is part of the key. Curve type `A03` (omitted repeated points) is expanded forward, never past the declared end (003 D-9, D-10, D-18, D-29). Nothing is aggregated in silver. Hourly values are computed in gold, which uses the finest resolution that fully covers an hour (003 D-20, a requirement on the gold spec).
- All timestamps are UTC and timezone-aware.

**3. Silver is a `MERGE` on the natural key, conditional on a value hash.** The key identifies the series and the interval (for ENTSO-E: zone, `period_start_utc`, `resolution`, plus `psr_type` and `direction` for generation, plus `sequence` for prices; 003 D-33). A matched row is updated only when its value hash differs; the hash is a change detector and no part of the key (002 D-11, D-19). Rows keep `first_seen_at`, `last_updated_at` and `revision_count`, none of which takes part in change detection (002 D-32; 003 FR-13). Rerunning an unchanged window therefore adds no commit to silver, quarantine or watermarks (003 NFR-7). A revision changes exactly one row, bumps `revision_count`, and leaves `first_seen_at` alone.

**4. Re-pull and backfill.**
- A regular run re-pulls at least the last 72 hours: `start` is the earlier of (oldest coverage plus 1 hour) and (`end` minus 72 hours), with `end` the run time floored to the hour (002 D-17, D-29; 003 D-6, FR-4).
- A gap of more than 7 days between the oldest coverage and `end` fails the run and asks for a backfill; exactly 7 days passes. A pair with no watermark fails the run (002 D-29; 003 D-7).
- A backfill takes `[start, end)` and pads its start: the effective window is `[start - 72 h, end)`, so revisions just before the window are picked up too (002 D-17, D-29; 003 FR-3). Backfill is the way to recover anything older than the re-pull.
- A backfill `--end` later than now floored to the hour is rejected: it would mark future hours as covered (002 D-39; 003 D-7).
- Day-ahead prices (ENTSO-E `A44`) are requested to `end` plus 48 hours in a regular run, and only within the window in a backfill. Their rows reach silver, but the watermark never moves past `end` minus 1 hour (003 D-16). EIA forecast requests create no watermark (002 D-38).

**5. The watermark records coverage, not values.** One row per realised stream: (source, route, respondent), with `covered_through`, the start of the last covered hour (002 D-38; 003 D-11, FR-14). For ENTSO-E the dataset is the route and the zone the respondent.
- It advances only after the silver `MERGE` of a chunk succeeded, to the chunk's last hour clipped to the run's `end`.
- It advances only over contiguous coverage: a chunk that starts after `covered_through` plus 1 hour is disjoint; its data is written, the watermark stays, and a warning logs both values.
- It never moves backwards: the advance is forward-only, and a concurrent writer causes a reread and a retry (002 D-42, D-43).
- A chunk with no data never advances it, in a regular run or a backfill (003 D-17, FR-18).

**6. Bad data does not move coverage (the D-51 guard).** If more than 5% of the records read in a chunk are quarantined, the chunk fails after bronze and quarantine are written and before the silver `MERGE` and the watermark advance (002 D-51; 003 D-5, FR-12). Exactly 5% passes. A record is one published point, counted before `A03` expansion; a series with an invalid header quarantines all its points (003 D-21). Without the guard a source format change would quarantine everything while the watermark advanced, the window would leave the 72-hour re-pull, and the data would be silently marked as covered. Fixing the cause and rerunning refetches the window, because the watermark did not move.

**7. No data is detected at the end of the run, and only warned about in a backfill.**
- In a regular run, after every other chunk has run and been committed, each (dataset, zone) with no data over its whole window is named in one error and the run fails (003 D-17, D-23, FR-18). Data missing only at the end of the window is accepted (partial lag), and day-ahead intervals after `end` do not count as data. A technical failure stops the run first and is never replaced by this check (003 D-23).
- ENTSO-E answers "no data" and "unknown EIC code" identically (HTTP 200, acknowledgement, code 999; 003 D-30), so this check is the only guard against a mistyped code.
- A backfill does not fail on such a pair: it logs one warning per pair and records the zone names under `empty_zones` in `ops.pipeline_runs.route_counts`; watermarks are untouched (003 D-35). Without the trace a mistyped code in a backfill would write nothing, succeed and go unnoticed.

**8. Last write wins.** `MERGE` has no ordering guard. Replaying an older payload (for example a future rebuild of silver from bronze) overwrites a newer value (002 design, known limitations). Normal runs always fetch fresh data, so the normal flow is unaffected. This is accepted for now and stated as a limitation, not hidden.

**9. The size of the re-pull window per source is open (002 OQ-20; 003 D-6).** All sources use 72 hours. Observed EIA publication lags at 2026-12-10T11Z, from the latest `period_start_utc` in silver: `region-data` about 1 hour, `fuel-type-data` about 1.2 days, `interchange-data` about 2.2 days, which leaves about 18 hours of margin under 72 hours for interchange (`docs/sources.md`, "Real run (spec 002, T10)"). ENTSO-E lag has not been measured (003 OQ-8; the real run of spec 003 is to measure it). A window per route is decided when per-series freshness measurements exist.

**10. Gold** is rebuilt from all of silver on every publish (amended with spec 005, which replaces "recomputed for affected windows only"; D-22 and design, "Trade-offs"): simpler and deterministic, and the score needs history; time and memory grow with history. `publish gold` writes the chosen window (by default every hour) with `MERGE`: a matched row changes only if a value differs, and a row the build no longer has is deleted. So unchanged silver adds no commit, and gold holds no orphan of a revision.

**11. Weather (Open-Meteo, specs/004)** follows decisions 1 and 3 to 8, with these differences:
- Values are model output. A forecast hour is stored in silver and later overwritten by the value of the same hour once past; past hours can change between model runs too (004 D-28). `revision_count` counts both.
- A regular run reads the Forecast API to `end` plus 48 hours, a backfill the Historical Forecast API; over the same hours the last write wins (004 D-3, D-24). The watermark never passes `end` minus 1 hour.
- `period_start_utc` is the hour a row describes: instant variables of time `T`, and the preceding-hour mean radiation of `T` plus 1 hour (004 D-9).
- An hour with any `null` is skipped and counted, never stored or quarantined, so it cannot overwrite a value (004 D-10).
- A backfill may not start before 2022-01-01 (004 D-23).

## Alternatives considered
| Option | Why not |
|---|---|
| Overwrite partitions per day | Simple, but rewrites more data than needed and loses revision metadata. |
| Full SCD2 on every fact | Complete history, but multiplies storage and complexity for little analytical value. History stays available through bronze and Delta time travel. SCD2 is reserved for `dim_region`. |
| Ignore revisions | Silent incorrectness; unacceptable given "correctness first". |
| Watermark = newest timestamp seen (a value watermark) | Forecasts and day-ahead prices have future timestamps and make stale actuals look fresh; an outage hole is skipped for good. A coverage watermark per realised stream avoids both (002 D-38). |
| Advance the watermark on an empty or disjoint chunk | Marks hours as covered that have no data, and hides gaps because the watermark never moves back. |
| Let a high quarantine share through and fix it later | Moves coverage over data that never reached silver; the window then drops out of the re-pull. Failing the chunk costs a rerun. |
| Fail a backfill on a pair with no data | A legitimate backfill of an old window can have empty pairs, and the failure would not tell a gap from a wrong code any better. A recorded warning keeps the run useful and leaves a trace. |
| Aggregate to hourly in silver | Loses the native resolution, and an hour republished at another resolution could not be told from a revision. Aggregation belongs in gold (003 D-9). |
| An ordering guard on `MERGE` (by `ingested_at` or a source revision number) | Not needed by the normal flow; ENTSO-E `revisionNumber` was 1 in every recorded document, so it is no usable order. Deferred until a rebuild-from-bronze command exists. |
| A coverage override for long upstream outages | Needs an audit trail; deferred to the orchestration spec. Until then `docs/runbook.md` says what can be done with the CLI (wait, or a backfill with data in its first chunk); a gap of 7 days or more with no data cannot be crossed (003 D-24). |

## Consequences
**Positive:** idempotent and auditable; no duplicates; a rerun adds no commit to silver; bad or missing data cannot move coverage; the revision rate (`revision_count`) is a measurable data-quality signal; backfill is the same command with a window.

**Negative and known limitations:**
- Each regular run re-reads at least 72 hours (more API calls; the throttle is 1 request per second per process).
- Revisions or late data older than 72 hours are applied only by a backfill.
- Rows deleted upstream stay in silver, and so do the rows of a series key that disappears.
- Last write wins (decision 8).
- An hour published again at another resolution keeps both versions in silver, because `resolution` is in the key; gold must choose (003 D-20).
- A chunk with no data never advances the watermark, so an upstream outage that covers a whole 7-day chunk cannot be crossed by the CLI, and one stuck pair blocks the regular run for all pairs (003 D-24; `docs/runbook.md`).
- Partial lag inside a window that has data is marked as covered (003 D-17); an outage inside such a window leaves no rows but advances coverage.
- Coverage says nothing about whether a series still publishes; per-series freshness over silver is required in the orchestration spec.
- Concurrent runs are not supported (003 D-8; 002 D-7).

## Revisit when
- 002 OQ-20 is decided with per-series freshness measurements (a window per route or dataset).
- A rebuild-from-bronze command is built (it needs an ordering guard, decision 8).
- The orchestration spec adds an audited coverage override.
