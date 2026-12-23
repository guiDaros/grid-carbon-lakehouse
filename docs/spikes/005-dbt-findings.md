# Spike 005 — dbt-duckdb over silver, and back to delta-rs

Run on 2026-12-23 with dbt-core 1.12.8, dbt-duckdb 1.12.0, DuckDB 2.0.1, deltalake 1.7.0 and
arro3-core 0.9.1. Evidence is `tests/integration/test_spike_dbt.py` (10 tests) unless another
source is named.

| Platform | Result |
|---|---|
| Windows 11, Python 3.12, local lake and Azurite 3.38.0 | 10 passed |
| Linux (WSL2, Ubuntu 22.04), Python 3.12.16, local lake and Azurite | 10 passed, starting with no DuckDB extensions installed |
| GitHub runner (ubuntu-24.04) | **Not run.** The `integration` job will run these tests on the PR |
| ADLS | **Not tested** |

The Linux run used the same working tree through `/mnt/d`, with its own virtual environment;
`tmp_path` was on the Linux file system.

## Findings

**F-1. dbt-duckdb reads silver with `delta_scan`, locally and on Azurite.** A dbt table model over
`delta_scan('<location>')` built and passed its test on both. The location is `duckdb_location(
table_uri(...))`, passed as a dbt var. All seven real silver schemas are readable, empty tables
included.
Evidence: `test_dbt_reads_silver_and_...[local]`, `[azurite]`,
`test_delta_scan_reads_every_real_silver_schema_also_when_empty`.

**F-2. Do not use dbt-duckdb's `delta` plugin: it needs pyarrow.** It loads a table through
`DeltaTable.to_pyarrow_dataset()` (read in `dbt/adapters/duckdb/plugins/delta.py`, 1.12.0; not run).

**F-3. Azurite access needs no key in any dbt file.** A plugin of ours (`configure_connection`)
calls `storage.configure_duckdb`, which reads the connection string from the environment. After the
Azurite build the account key was in none of the files of the dbt project, its logs and target
directory, or the DuckDB database. The DuckDB documentation shows `delta` on Azure with
`credential_chain` only; a `CONNECTION_STRING` secret working with `delta_scan` is an observation.
Evidence: the key check at the end of `test_dbt_reads_silver_and_...[azurite]`.

**F-4. pyarrow is not needed.** `Table.from_arrow(connection.sql(...))` (Arrow PyCapsule into
arro3) returns the result, `timestamp[us, UTC]` included, and `delta_io.merge` wrote it to a gold
table. pyarrow is not installed (`uv.lock` has none). Only DuckDB's own Arrow helpers ask for it:
`to_arrow_table()` raises `ModuleNotFoundError`.
Evidence: `test_dbt_reads_silver_and_...`, `test_a_delta_scan_result_needs_no_pyarrow_and_fetch_helpers_do`.

**F-5. The exported schema never equals the Delta schema as it is.** Three differences:

| Difference | Behaviour | What publish must do |
|---|---|---|
| Nullability | Every exported field is nullable, although the model has an enforced contract and a `not_null` constraint | Compare names and types, check the NOT NULL columns for nulls, then rebuild with the Delta schema |
| Time zone label | The label is the session `TimeZone` (here `America/Sao_Paulo` by default) | Set `TimeZone = 'UTC'` on dbt's connection and on the one that reads the result |
| Integer sums | `sum()` of a BIGINT is HUGEINT, exported as `decimal128(38, 0)` | Cast in the model; contracts fix the type |

`delta_io.merge` refused the unconformed table (`SourceSchemaError`), so the existing schema check
catches all three. Evidence: the three tests named after these behaviours, and the `nullable`
assertion in the dbt test.

**F-6. dbt keeps the database open after `dbtRunner().invoke()` returns.** On Windows the `.duckdb`
file could not be read afterwards (`PermissionError`) until
`DuckDBConnectionManager.close_all_connections()` was called (an internal of dbt-duckdb, not a
documented API). A second `duckdb.connect` in the same process worked without it. Not observed on
Linux, where open files can be read.

**F-7. The `delta` and `azure` extensions are not bundled: they are downloaded at first use.**

| Extension | Windows (amd64) | Linux (amd64) |
|---|---|---|
| `delta` | 83 MB | 103 MB |
| `azure` | 48 MB | 27 MB |

They are cached in `~/.duckdb/extensions/<version>/<platform>/`.

| Situation | Behaviour |
|---|---|
| Empty extension directory, repository unreachable | `INSTALL delta` raises `IOException`; `delta_scan` fails too |
| Extension already in the directory, repository unreachable | `INSTALL` is a no-op, `LOAD` and `delta_scan` work |
| `INSTALL` with another repository configured than the one the file came from | Refused: "origin is different" (`LOAD` still works) |

So: a developer machine works offline after the first run (per DuckDB version: an upgrade downloads
again); a fresh CI runner downloads on every job unless the directory is cached; the production
image (no network guarantee at start) should have the two extensions installed at build time.
`icu` and `parquet` are statically linked. Evidence: the four extension tests;
[DuckDB, installing extensions](https://duckdb.org/docs/2.0/extensions/installing_extensions.html).

Note: the 004 and earlier integration tests already download these extensions in CI; dbt adds no new
download.

**F-8. dbt sends usage statistics unless told not to.** The spike sets
`send_anonymous_usage_stats: false` in `dbt_project.yml` and `DO_NOT_TRACK=1`. The production
project must too.

**F-9. Installing `dbt-core` 1.12 downloads a binary from GitHub.** It requires
`dbt-core-experimental-parser` (2.0.15), which PyPI ships as a source distribution only; its build
backend fetches the platform's binary from `github.com/dbt-labs/dbt/releases` and checks it
against a SHA-256 listed inside the source distribution, which `uv.lock` pins by hash. So
`uv sync` on a clean machine, CI and an image build need GitHub as well as PyPI. Nothing here
runs that binary (`--use-v2-parser` is not set).

**Pinning 1.11 was tried (2026-12-23) and does not resolve.** `uv add "dbt-core>=1.11,<1.12"
"dbt-duckdb>=1.11,<1.12"` fails, also with `requires-python` limited to 3.12:

> Because mypy>=2.4.1 depends on pathspec>=1.0.0 and dbt-core>=1.11.2rc1,<=1.11.17 depends on
> pathspec>=0.9,<0.13, we can conclude that dbt-core>=1.11.2rc1,<=1.11.17 and mypy>=2.4.1 are
> incompatible.

(1.11.0 and 1.11.1 are yanked.) The project stays on 1.12 (spec 005 D-24).

For a later decision, in a scratch copy outside the repository, with `mypy>=1.19,<2` it does
resolve: `dbt-core` 1.11.17, `dbt-duckdb` 1.11.1, `mypy` 1.19.1, 97 packages instead of 103, no
`dbt-core-experimental-parser`, no `metricflow`, no source-only package. There the 10 spike tests
passed on Windows and WSL (local and Azurite), and `mypy` reported no issue on Windows.
`override-dependencies` to force `pathspec` past dbt's bound was not tried.

## Not verified
- ADLS, and any credential other than the Azurite connection string (`storage.py` handles no other).
- Memory and time of a build over months of data.
- `dbt build` with several threads against `delta_scan` (the spike ran one).
- Whether DuckDB's `sum` / `avg` over doubles returns identical bits across runs with several
  threads. Spec 005 does not rely on it (D-19).

## Consequences for the ADRs
- ADR-0009: confirmed for the dbt/gold path on local and Azurite (F-1, F-4), with the conform step
  of F-5. Status line updated.
- ADR-0004: DuckDB via dbt-duckdb confirmed for reading silver; the extension download is a new
  operational consequence (F-7). Status stays Proposed: the benchmark is not run.
