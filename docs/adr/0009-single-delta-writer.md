# ADR-0009: delta-rs is the single Delta writer; dbt-duckdb computes, a CLI step publishes gold

- **Status:** Accepted — spike 001 SQ-3 on Azurite: concurrent MERGEs conflict; ADLS not yet tested; spike 005 (2026-12-23) confirmed the dbt/gold write path on a local lake and Azurite, without pyarrow
- **Date:** 2026-11-16

## Context
dbt-duckdb is our modelling tool. DuckDB's `delta` extension can now write to Delta tables, but write support is limited to inserts (no `MERGE`/upsert), while our silver and gold layers need upserts for revised data (ADR-0005). Having several libraries write to the same Delta tables increases the risk of protocol/feature incompatibilities.

## Decision
- **All Delta writes** (bronze, silver, gold, ops) go through **delta-rs**.
- **dbt-duckdb** reads silver via `delta_scan`, builds and tests gold models inside DuckDB (with model contracts).
- **`gridcarbon publish gold`** writes the tested gold relations to Delta with delta-rs (`MERGE` for incremental facts, overwrite for small dimensions). Spec 005: the fact `MERGE` also deletes the rows of the published window that the build lacks, and a dimension is overwritten only when its content changed.
- Publishing happens only after `dbt build` succeeds → failed tests block bad data from reaching gold.

## Alternatives considered
| Option | Pros | Cons |
|---|---|---|
| DuckDB native Delta `INSERT` from dbt | One step fewer | No `MERGE`; second writer library; newer, less battle-tested write path |
| Gold as plain Parquet (dbt `external` materialization) | Simplest | No ACID/time travel on gold; readers may see partial writes |
| Gold stays in a `.duckdb` file | Very simple | A database file on blob storage isn't a lakehouse table; poor multi-reader story |

## Consequences
**Positive:** one write path with `MERGE` everywhere; a natural "quality gate" between dbt and published gold; consistent table features.
**Negative:** an extra step and a little glue code (DuckDB → Arrow → delta-rs); gold briefly lives in DuckDB before publishing (memory bound by gold size — small for this project).

## Confirmed by spike 005 (`docs/spikes/005-dbt-findings.md`)
- dbt-duckdb reads silver with `delta_scan`; dbt-duckdb's `delta` plugin is not used (it needs pyarrow).
- DuckDB results reach delta-rs through the Arrow PyCapsule interface (`arro3`).
- The publish step must conform the result: DuckDB exports every column as nullable, labels timestamps with the session time zone and exports integer sums as `decimal128`.

## Revisit when
DuckDB's Delta extension supports `MERGE` and is proven stable with delta-rs-written tables.
