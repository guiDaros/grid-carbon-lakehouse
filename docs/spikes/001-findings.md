# 001 — Storage spike findings

Integration runs of the final tests were recorded on Windows 11 (2026-12-02T01:26Z) and in a Linux
x86_64 container (01:27Z), 64 passed on each: **not verified**, no log is retained. The storage
code and the spike tests have not changed since commit `2efb845` (2026-12-02T01:30Z, `git log`).
Dates without a time are local (UTC-3); times marked `Z` are UTC.

How to read the evidence: a named test is in `tests/integration/`. An **ad-hoc probe** is a
one-off command with no test. **Output not retained** means the claim was recorded here during
the work, but no command output was found for it when this file was checked on 2026-12-03;
such a claim is **open** until it is re-run.

## Summary

CI results are known for PR #7 only (T9: the SQ-2 and DuckDB setup redaction rows). `gh pr checks 7`
on 2026-12-02 showed four successful checks: gitleaks, integration, lint + types, unit tests. The
SQ-2 endpoint test was relaxed after that PR (see SQ-2). Other PRs were not checked, so their
CI entries are "not verified".

The Linux column rests on the T9 and T10 output below. No test output is retained for Windows, or
for SQ-4 on any platform, so those entries are "not verified" and SQ-4's PASS is as recorded.

| Question | Result | Windows | Linux | CI | In one line |
|---|---|---|---|---|---|
| SQ-1: delta-rs create, append, `MERGE` on `file://` and `az://` | **PASS** | not verified | passed | not verified | Works on both, including a local path with a space. |
| SQ-2: DuckDB `delta_scan` of a delta-rs table on Azurite | **PASS** | not verified | passed | passed (PR #7) | Same rows as delta-rs after a `MERGE`; no fallback needed. |
| SQ-3: concurrent writers on Azurite | **PASS** (Azurite only) | not verified | passed | not verified | SQ-3a: two appends both commit, through delta-rs's commit retries. SQ-3b: of two concurrent `MERGE`s one commits and the other raises `CommitFailedError`, even for different rows. |
| SQ-4: DuckDB → Arrow → delta-rs `MERGE` keeps types | **PASS** (with a fallback for the publish step) | not verified | not verified | not verified | Exact types survive; a source of another type is cast silently, sometimes changing the value. dbt criterion deferred to the gold spec. |
| SQ-5: re-running a `MERGE` is idempotent | **PASS** | not verified | passed | not verified | Needs a change predicate on the update clause. |
| SQ-6: pinned protocol, readable by DuckDB | **PASS** (with a fallback) | not verified | passed | not verified | DuckDB must be given a plain local path: it cannot read a `file:///` URI on Windows. |
| Redaction: DuckDB setup errors do not expose the account key | **PASS** (with a fix) | not verified | passed | passed (PR #7) | Raw DuckDB quotes the key; `configure_duckdb` drops its message. Setup only. |
| Redaction: delta-rs errors logged through our logger | **NOT VERIFIED** | not verified | not verified | not verified | The tests pass, but the 403 did not echo the key, so they do not exercise the redactor. |
| Endpoint: delta-rs connects to the configured endpoint | **PASS** (with a fix) | not verified | passed | not verified | `use_emulator=true` made delta-rs ignore the endpoint; it is now explicitly `false`. |

## Open

What this spike does not prove:

- **ADLS behaviour.** Everything on `az://` ran against Azurite. Concurrency (SQ-3) and access
  have to be re-checked on ADLS in week 6.
- **Redaction of delta-rs errors: NOT VERIFIED.** No delta-rs error that carried a credential
  was produced, so the redactor was not exercised on one.
- **The dbt criterion of SQ-4.** Not verified; deferred to the gold spec.
- **EIA data endpoints: AC-4 is met by the run below.** No cause is established for the HTTP 503 on
  2026-12-03.
  - **Successful run** (observation; no raw output is retained beyond this note): `date -u`
    2026-12-04 12:13:21 UTC; `gridcarbon check-credentials` exit 0; EIA OK at
    2026-12-04T12:13:23.649791Z; ENTSO-E OK at 2026-12-04T12:13:35.884322Z; both with `run_id`
    `98fc671fa56d480fb5f9f3a01a7287ef`.
  - `region-data`, `fuel-type-data` and `interchange-data` returned HTTP 200 at about 12:12 UTC on
    2026-12-04 (observation). `retail-sales` was not re-run on 2026-12-04; its 2026-12-03 503 entry
    stands as history, as do the other entries below.
  - **Key complete** (40 characters, as reported by the human), all on 2026-12-03:
    - `check-credentials`, reported at 2026-12-03T13:04:20Z: EIA 503, ENTSO-E OK.
    - `curl` on `region-data` data: 503 (time not recorded).
    - `curl` on `retail-sales` data (`frequency=monthly`, `data[0]=revenue`, `length=1`): 503 (time
      not recorded; the human reported 13:13 UTC, it was not logged).
  - Metadata endpoints return HTTP 200 with the same key (time not recorded):
    `https://api.eia.gov/v2/`, `/v2/electricity/` and `/v2/electricity/rto/region-data/`.
  - **Key not confirmed:** earlier attempts, all 503, in UTC: 2026-12-02 22:35:57, 22:40:51,
    22:42:17, 22:42:54, 22:44:32; 2026-12-03 11:56:41, 11:57:42. They may have used an incomplete
    copy of the key, which was corrected later.
  - Two data routes were unavailable on the same day, which suggests the EIA data service rather
    than the route; this is not established. An email to EIA support is pending (no reply recorded).
- **Claims marked "not verified (output not retained)"** in the sections below:
  - SQ-1: the failure with a directory named `a%20b`.
  - SQ-2: the first Windows run and its error 12029.
  - SQ-4: the `IS DISTINCT FROM` error text, the silent rounding of a DuckDB cast, and the dbt
    dependency facts.
  - SQ-6: the nanosecond, naive-append and URI-form probes, reading the raw `file:///` URI (Windows
    failure, Linux pass), and the offline `INSTALL delta` check.
  - DuckDB setup errors: the results of the first T9 test version, including the 403 on scan.
  - Endpoint: the environment-variable probes, the three failing cases and the 25–29 s timing.
  - Other observations: the Windows time zone errors.

**ENTSO-E: not open.** With the 30 s timeout (`main` at `376c6f3`), three runs were reported OK:
2026-12-03T11:56:43Z, 2026-12-03T11:57:53Z and 2026-12-03T13:04:34Z. It is not known whether the
last one and the `check-credentials` run reported at 13:04:20Z are one run: no log line with a
`run_id` is in the repository.

With the earlier 10 s timeout, of four runs on 2026-12-02, two were OK and two timed out. The
timeout was raised after an unauthenticated probe took 17.6 s. Both are recorded in `design.md` and
in a comment in `src/gridcarbon/sources/credentials.py`; the runs and the probe themselves are
**not verified** (no log).

The EIA, ENTSO-E and `gh pr checks 7` results are as reported by the human: not verified from the
repository, which does not hold their output.

**T13 is ticked.** The claims that blocked it are marked "not verified (output not retained)"
and listed above under Open. AC-4 is met (see the EIA entry under Open).
ADR-0001 and ADR-0009 are accepted on the basis of this spike (see docs/adr/); ADR-0010 and ADR-0011
were already Accepted and were not changed.

## Versions

| Component | Version |
|---|---|
| deltalake (delta-rs) | 1.7.0 |
| duckdb | 2.0.1 |
| httpx | 0.29.0 |
| DuckDB `delta` extension | f41762b37b (repository `core`; `windows_amd64` on 2026-12-03, `linux_amd64` in T9) |
| DuckDB `azure` extension | bf93a0af8f (repository `core`; `windows_amd64` on 2026-12-03, `linux_amd64` in T9) |
| azure-storage-blob | 12.31.1 (test fixtures only) |
| arro3-core | 0.9.1 (installed by deltalake; builds test data, and reads DuckDB results in SQ-4) |
| Azurite | 3.38.0, `sha256:c26024d62bf4a5b88a40968afd217234c00e1fc9a4790dc6105d1ca7979f6eec` (from `docker-compose.yml`; the release is the comment there) |
| Python | 3.12.16 (Windows on 2026-12-03; T8 and T11a: not verified); 3.12.3 (T9, T10) |
| Platforms | Linux x86_64 (local host, T9 and T10). Not verified: Windows 11 (local) and a `python:3.12-slim` container, T8 and T11a |

Versions on Windows (abbreviated, not raw output); the last line lists the DuckDB extensions:

```text
2026-12-03T12:23:50Z
$ uv run python --version
Python 3.12.16
$ uv run python -c "import deltalake, duckdb, httpx; print(deltalake.__version__, duckdb.__version__, httpx.__version__)"
1.7.0 2.0.1 0.29.0
[('azure', 'bf93a0af8f', 'core', True), ('delta', 'f41762b37b', 'core', True)]
```

Output of the T9 run, as printed (pytest output trimmed to its result lines):

```text
2026-12-01T12:21Z
$ uv run python -c "..."  # duckdb version, platform, duckdb_extensions()
python 3.12.3
duckdb 2.0.1 linux_amd64
azure bf93a0af8f core
delta f41762b37b core
$ uv run pytest -m integration -rxXs
tests/integration/test_spike_sq5.py ......                               [ 60%]
tests/integration/test_spike_sq6.py ..................                   [100%]

===================== 46 passed, 460 deselected in 13.17s ======================
$ uv run pytest

====================== 460 passed, 46 deselected in 2.06s ======================
$ SQ-2 and DuckDB redaction
tests/integration/test_spike_sq2.py::test_duckdb_reads_the_az_table PASSED [ 25%]
tests/integration/test_spike_sq2.py::test_duckdb_connects_to_the_configured_endpoint PASSED [ 50%]
tests/integration/test_spike_redaction.py::test_duckdb_quotes_the_key_in_a_parser_error PASSED [ 75%]
tests/integration/test_spike_redaction.py::test_configure_duckdb_does_not_expose_the_key PASSED [100%]
======================= 4 passed, 2 deselected in 7.74s ========================
```

## How to reproduce

```bash
docker compose up -d azurite
uv run pytest -m integration -rxXs
```

| Platform | Integration | Unit (`uv run pytest`) | xfail |
|---|---|---|---|
| Windows 11 | 42 passed | 460 passed | none (run not verified) |
| Linux container | 42 passed | 460 passed | none (run not verified) |
| Linux host (T9) | 46 passed | 460 passed | none |
| Linux host (T10) | 51 passed | 460 passed | none |
| Windows 11 (T11a, before the SQ-2 test change) | 63 passed, 1 failed (SQ-2 endpoint test, see SQ-2) | 460 passed | none (run not verified) |
| Windows 11 (T11a, final) | 64 passed | 460 passed | none (run not verified) |
| Linux container (T11a, final) | 64 passed | 460 passed | none (run not verified) |

The Linux container runs used a temporary container sharing the Azurite container's network,
with the repository's non-ignored files copied in (no `.env`). It is not the GitHub Actions
runner. The unit suite has grown since (T12 added tests): 512 passed on Windows on 2026-12-03,
and the integration suite was not re-run that day (both not verified).

## SQ-1 — PASS

**Evidence:** `tests/integration/test_spike_sq1.py`, on a local path, a local path with a
space, and Azurite.

- `create_table` → version 0, no rows; append → version 1; `MERGE` → version 2, with 1 row
  inserted and 1 updated; contents read back equal the expected rows, including microsecond
  UTC timestamps and a NULL.
- `%20` check: the URI contains `lake%20with%20space`; data and `_delta_log` are written to
  the directory `lake with space`; no path containing `%` is created; the table reopens from
  the same URI.
- `az://`: the commit files and Parquet files are blobs under the expected container prefix.
- Creating a table that already exists raises `DeltaError` and leaves its rows unchanged.

**Fallback:** none needed.

**Edge case found (not fixed):** a local directory whose name literally contains a percent
escape fails. For a directory `a%20b`, `table_uri` correctly gives `a%2520b`, but delta-rs 1.7.0
decodes it twice and `create_table` raises `DeltaError` (it looks for `...\a b\...`). Observed
with an ad-hoc call to `table_uri` + `create_table`; no test covers it: not verified (output not
retained). It fails loudly, and the fix is to avoid `%` in the storage path.

## SQ-2 — PASS

**Evidence:** `tests/integration/test_spike_sq2.py`, on Azurite, with the `delta` and `azure`
extensions and DuckDB set up by `storage.configure_duckdb`.

| Test | Result |
|---|---|
| `test_duckdb_reads_the_az_table`: after a `MERGE`, `delta_scan` returns the same rows as delta-rs and as the expected merged contents | PASS |
| `test_duckdb_connects_to_the_configured_endpoint`: with the table on the real Azurite and the connection string pointing at a dead port, the scan fails with an `IOException` (the message is not checked, see below) | PASS |

- The rows include microsecond UTC timestamps and a NULL. Column types were not checked on
  `az://`: SQ-6 checks them locally and SQ-4 covers the round trip.
- First Windows run (2026-12-01, T11a), not verified (output not retained):
  `test_duckdb_reads_the_az_table` passed.
  `test_duckdb_connects_to_the_configured_endpoint` failed on its message assertions only: the
  scan did fail with an `IOException`, but on Windows the message (`Error Code: 12029: A
  connection with the server could not be established.`) names no port. On Linux (T9) it
  named the dead port and not the real one (output not retained).
- **Change (2026-12-01, human decision):** the test no longer checks the message, only that
  the scan raises `IOException`. That still proves the endpoint is used: the table exists on
  the real Azurite and the account and key are correct, so the scan can only fail because it
  went to the dead endpoint. What is lost: the test no longer shows which host was contacted.
  The delta-rs checks in `test_spike_endpoint.py` still assert the port in the message; they
  pass on Linux (Windows: not verified).

**Fallback:** none needed.

## SQ-3 — PASS on Azurite

**Evidence:** `tests/integration/test_spike_sq3.py`, on Azurite only. Each writer is a separate
(spawned) process. Both open the table at version 1 and then wait at a barrier, so neither can
commit before both have loaded that version; every test asserts the loaded versions.

| Test | Writers | Observed | Result |
|---|---|---|---|
| `test_concurrent_appends_both_succeed` (SQ-3a) | two appends | both commit; versions 0–3; initial and both appended rows present | PASS |
| `test_concurrent_appends_collide_without_commit_retries` (SQ-3a control) | two appends, `max_commit_retries=0` | one commits, one raises `CommitFailedError`; version 2; only the winner's row added | PASS |
| `test_one_of_two_concurrent_merges_fails[same row]` (SQ-3b) | two `MERGE`s updating one key | one commits, one raises `CommitFailedError`; version 2; only the winner's value | PASS |
| `...[first insert of the same key]` | two `MERGE`s inserting one new key | same; the key appears once | PASS |
| `...[different rows]` | two `MERGE`s updating different keys | same: the second **also fails** | PASS |

**Fallback:** none needed for either question. delta-rs detects the conflict, so ADR-0010 does
not need to be revisited on this evidence.

Output of the T10 run, as printed (pytest output trimmed to the SQ-3 and result lines):

```text
2026-12-01T14:17Z
$ uv run python -c "..."  # python, deltalake, platform
python 3.12.3
deltalake 1.7.0
Linux x86_64
$ uv run pytest -m integration -rxXs -v
tests/integration/test_spike_sq3.py::test_concurrent_appends_both_succeed PASSED [ 45%]
tests/integration/test_spike_sq3.py::test_concurrent_appends_collide_without_commit_retries PASSED [ 47%]
tests/integration/test_spike_sq3.py::test_one_of_two_concurrent_merges_fails[same row] PASSED [ 49%]
tests/integration/test_spike_sq3.py::test_one_of_two_concurrent_merges_fails[first insert of the same key] PASSED [ 50%]
tests/integration/test_spike_sq3.py::test_one_of_two_concurrent_merges_fails[different rows] PASSED [ 52%]
===================== 51 passed, 460 deselected in 18.25s ======================
$ uv run pytest
====================== 460 passed, 51 deselected in 2.00s ======================
```

The five SQ-3 tests then passed in each of 23 further consecutive runs on the same machine
(output not retained).

**Limitation: this does not prove ADLS.** Azurite is an emulator. Whether ADLS rejects the
second creation of a commit file in the same way was not tested, nor were throttling, network
latency, or a commit that succeeds but whose response is lost. Re-check once in week 6.

- `CommitFailedError` (`deltalake.exceptions`) is what both a logical conflict (SQ-3b) and
  exhausted commit retries (the control) raise: the class alone does not tell them apart. The
  tests do not assert the message text. Only deltalake 1.7.0 was run; `pyproject.toml` allows
  newer versions, `uv.lock` pins this one.
- All tests use one small unpartitioned table and a `MERGE` matching on `(region, ts)`. Other
  layouts or match predicates were not tested.

**Requirements for the pipeline specs** (no retry code exists yet):

- The ops writer needs retry-with-reread: delta-rs let a concurrent append through, but raised
  on a concurrent `MERGE`, leaving the loser's change unwritten.
- A retried watermark update must not move the watermark backwards: the update condition has to
  require a newer value, or the loser can overwrite the winner with an older one.
- Jobs updating different rows of one ops table (e.g. watermarks of different sources) must
  expect conflicts.

## SQ-4 — PASS, with a fallback for the publish step

**Scope (changed 2026-12-01):** T11 was split. T11a, this section, is the round trip without
dbt. T11b, the dbt-duckdb project, is deferred to the gold spec (see "dbt criterion" below).
dbt with `az://` moved to the gold spec (see `design.md`).

**Evidence:** `tests/integration/test_spike_sq4.py`, on a local table created by
`create_table`. DuckDB builds the rows with SQL, hands them over through the Arrow C stream
interface (`RecordBatchReader.from_arrow(relation)`, no pyarrow), and delta-rs merges them.
The export, round-trip, re-run and wider-decimal tests run with the session `TimeZone` set to
`UTC` and to `America/Sao_Paulo`. The silent-cast tests run only with `America/Sao_Paulo`. The
rejected-value tests (decimal overflow, NULL key) do not set it.

| Check | Result |
|---|---|
| DuckDB exports `TIMESTAMPTZ` as `timestamp[us]` labelled with the **session** time zone, not `UTC` | As expected (label = session zone) |
| Exact types (`timestamp` UTC, `decimal(10,2)`, `string`): values come back unchanged, including the instant and microseconds under a `America/Sao_Paulo` session, the extremes ±99999999.99, NULL decimal, non-ASCII text, and `''` kept apart from NULL | PASS |
| The Delta schema is unchanged and the protocol stays reader 1 / writer 2 without features | PASS |
| Re-running the same round trip: 0 rows inserted or updated, no commit, same files | PASS |
| `SUM` widens `DECIMAL(10,2)` to `DECIMAL(38,2)`; merged into `decimal(10,2)` without change | PASS |
| A value that does not fit `decimal(10,2)`, or a NULL key into a NOT NULL column, fails and writes nothing | PASS (`ValueError` / `DeltaError`) |

**What does not hold:** delta-rs casts a source column of another type to the target type
during `MERGE` without any error, and some of those casts change the value (tested, as
characterisation):

- `DECIMAL(10,3)` 12.345 is stored as **12.35** (rounded).
- `DOUBLE` 0.1 + 0.2 is stored as 0.30 (only `DOUBLE` was tested).
- A naive `TIMESTAMP` 12:00:00.123456 is stored as **12:00 UTC**, even with the session in
  `America/Sao_Paulo`, where it was meant as 15:00 UTC.

A NULL key is rejected by value (see the table). How DuckDB declares the nullability of the
exported fields is not asserted by any test.

**Fallback (for the publish step, gold spec):** do not rely on `MERGE`'s implicit casts. Before
merging, the publish step compares the source Arrow schema with the target's and refuses any
type difference, except the time zone label of a timestamp, which only names the zone the
instant is displayed in. dbt model contracts make the gold models produce the exact types.
Explicit casts alone, as the requirement's fallback reads, would not be enough: a DuckDB cast to
`DECIMAL(10,2)` rounds just as silently: not verified (output not retained). Nothing was added
to `src/` in 001, as no publish step exists yet.

### Rule: parenthesise every `IS DISTINCT FROM` in delta-rs 1.7.0 predicates

In a `MERGE` predicate, delta-rs 1.7.0 parses
`target.a IS DISTINCT FROM source.a OR target.b IS DISTINCT FROM source.b` as
`target.a IS DISTINCT FROM (source.a OR target.b) ...`, and the `MERGE` fails with
`type_coercion ... Cannot infer common argument type for logical boolean operation
Decimal128(10, 2) OR Boolean` (seen in T11a, before the parentheses were added; the error text is
not verified (output not retained)).

**Rule:** wrap each comparison in its own parentheses:
`(target.a IS DISTINCT FROM source.a) OR (target.b IS DISTINCT FROM source.b)`. It applies to
every multi-column change predicate that SQ-5 requires. Here the failure was loud; whether
some column types would instead parse into a valid but wrong predicate was not tested, so the
rule is mandatory, not a fix to apply when an error shows up. Re-check on a delta-rs upgrade.

### dbt criterion: not verified in spec 001

The criterion "dbt model built from `delta_scan` through `dbtRunner`" (T11b) was not run, and
is moved to the gold spec. Reason: the dependency set was not within the approval. The dependency
facts below are not verified (output not retained):

- The dbt-core 1.12.x line requires `dbt-core-experimental-parser` (2.0.11 was pulled by the
  dbt-duckdb 1.11.1 install): a Rust binary of about 275 MB, downloaded from github.com at
  build time and not hash-pinned in `uv.lock`.
- The dbt-core 1.11.x line conflicts with the approved `pathspec` 1.0.4.

The round-trip results above (T11a) answer the type question without dbt: they do not depend
on this criterion.

## SQ-5 — PASS

**Evidence:** `tests/integration/test_spike_sq5.py`, on the same three locations.

- The second run of the same `MERGE` with the same input reports 0 rows inserted, updated and
  deleted and 0 files added and removed. delta-rs writes **no commit**: the version stays 2
  and the set of live files is the same. Contents are identical.
- This depends on the update predicate
  `target.demand_mw IS DISTINCT FROM source.demand_mw`. With a bare
  `when_matched_update_all()`, the contents are still equal but every matched row is rewritten
  and a new version replaces the data files (second test in the file).

**Fallback:** none needed.

**Requirement for the pipeline specs:** every `MERGE` needs a NULL-safe change predicate over
all non-key *business* columns. Per-run metadata (for example an ingestion timestamp) must be
left out of it, or every re-run becomes a data change. Duplicate keys in the source were not
tested.

## SQ-6 — PASS, with a fallback

**Evidence:** `tests/integration/test_spike_sq6.py`.

| Check | Windows | Linux |
|---|---|---|
| Protocol is reader 1 / writer 2, no features, after create, append and `MERGE` (local and `az://`) | not verified | PASS |
| `create_table` rejects a schema needing a feature, writing nothing (local and `az://`) | not verified | PASS |
| DuckDB `delta_scan` of `duckdb_location(table_uri(...))`, local | not verified | PASS |
| DuckDB `delta_scan` of the raw `file:///` URI, local (before the fallback): not verified (output not retained) | **FAIL** | PASS |

DuckDB reading `az://` tables is covered by SQ-2.

### Pinning the versions is not enough

With `delta.minReaderVersion=1` and `delta.minWriterVersion=2` configured, delta-rs still
creates a 3/7 table with `timestampNtz` when the schema has a timestamp without time zone,
without any error (test `test_delta_rs_alone_upgrades_...`). An ad-hoc probe showed that
nanosecond UTC timestamps also add `timestampNanos`: not verified (output not retained).
`create_table` therefore first creates the schema on a throwaway local table and raises
`ValueError` if the resulting protocol differs from the pinned one.

This guards table creation only. A later schema evolution (`schema_mode="merge"`) does not go
through `create_table`. An append with a naive timestamp into a UTC column was rejected with
`SchemaMismatchError` (ad-hoc probe): not verified (output not retained).

### The Windows failure

Recorded on 2026-11-30, when the test passed the `table_uri` value straight to `delta_scan`. The
error text and the probes below are not verified (output not retained):

```
_duckdb.IOException: IO Error: Cannot open file "D:\C:\Users\<user>\AppData\Local\Temp\...\lake with space\silver\eia\spike_duckdb\part-00000-....snappy.parquet": The filename, directory name, or volume label syntax is incorrect.
```

- The extension turns `file:///C:/...` into `/C:/...` and prefixes the current drive. Reading
  the log works (`DESCRIBE` succeeded in an ad-hoc probe); opening the data files does not.
- It is unrelated to `%20`: a path without spaces fails the same way.
- Ad-hoc probes: a native or forward-slash path worked, including names with spaces, `#` and a
  non-ASCII letter. The non-standard `file://C:/...` also worked; `file:/C:/...` and
  `file://localhost/C:/...` failed.

### Fallback taken

SQ-6's listed fallback (pin protocol/features) is in place and does not address this. The
fallback taken is `storage.duckdb_location(uri)`: a `file:///` URI becomes the decoded local
path with forward slashes (`C:/data/lake`, `/data/lake`); an `az://` URI is returned
unchanged. `table_uri` is still the only function that builds table paths. Unit tests cover
Windows and POSIX paths on whichever platform runs them, including spaces, `#`, `%` and a
non-ASCII letter.

**Rule:** every URI given to DuckDB or dbt for `delta_scan` goes through
`duckdb_location`. Nothing enforces this yet. No test reads the raw URI any more, so a DuckDB
release that fixes it will go unnoticed.

### `INSTALL delta` needs network the first time

The extension is not built into the DuckDB package. With an empty extension directory,
`INSTALL delta` fails when the repository is unreachable
(`Failed to download extension "delta" at URL "http://extensions.duckdb.org/v2.0.1/windows_amd64/delta.duckdb_extension.gz"`);
it succeeds online, and later offline runs work from the cache
(`~/.duckdb/extensions`). Checked ad hoc by setting `extension_directory` to an empty folder
and `http_proxy` to a closed port: not verified (output not retained).

The `azure` extension is installed the same way (`INSTALL azure`); its offline behaviour was not
checked.

Consequences: the CI integration job downloads the extensions on every run (an external network
dependency, though not a data API call), and a production image will need them pre-installed.

## DuckDB setup errors — PASS, with a fix

### Found

DuckDB 2.0.1 parser errors quote the failing SQL, cut to a window around the error. The
`CREATE SECRET` statement holds the whole connection string, account key included.

This paragraph is not verified (output not retained). The first version of the T9 test broke the
statement in five ways and used a wrong key, with `AccountKey` before `BlobEndpoint`. All six
cases passed, **which was misleading**: in the syntax errors, the cut happened to leave out all
of the key, or all but its `==` padding. An ad-hoc probe with a fake 88-character key then
showed (longest run of key characters found; output not retained):

| Connection string order and breakage | Exception text | Redacted log |
|---|---|---|
| `AccountKey` before `BlobEndpoint`, syntax error after the string | 2 | 2 |
| `AccountKey` before `BlobEndpoint`, stray quote after the key | 2 | 2 |
| `AccountKey` first, syntax error before the string | 43 | 2 |
| `AccountKey` last, syntax error after the string | **56** | **56** |

Redaction works by name (`AccountKey=`). When the quote starts inside the key, the name is gone
and the key reaches the log. The exception text is never redacted.

The errors were provoked by editing the statement. No input that breaks the statement built by
`duckdb_setup_statements` is known (not searched for systematically).

### Fix

`storage.configure_duckdb` runs the setup statements and, on any error, raises
`DuckDBSetupError("DuckDB storage setup failed (<original class>)")` from `None`, keeping neither
the original exception as cause nor as context. DuckDB's diagnostic is lost.

### Evidence

`tests/integration/test_spike_redaction.py`, with a fake 88-character key as the last entry of the
connection string and a syntax error after that string:

| Test | Result |
|---|---|
| `test_duckdb_quotes_the_key_in_a_parser_error` (control): without the function, part of the key is in the exception text and in the redacted log | PASS |
| `test_configure_duckdb_does_not_expose_the_key`: key absent, whole or any 12-character run, from the exception text and traceback, the structured log and the console | PASS |

The second test was also run once against two unprotected replacements of the function (plain
execution; same class and message but with the original error as cause). It failed both times
(output not retained).

Not covered:

- Errors after setup, such as from `delta_scan`. A wrong key gave a 403 on scan that did not
  contain the key (observed in the first version of the test; no test covers it now):
  not verified (output not retained).
- Callers that execute `duckdb_setup_statements` themselves. Nothing enforces the use of
  `configure_duckdb`, and dbt-duckdb (gold spec) configures its own connection.

## Redaction of delta-rs errors logged through our logger — NOT VERIFIED

An `az://` authentication failure (403) did not echo the key. **It therefore does not
exercise the redactor**: whether a library error that did carry a credential would be
redacted when logged through our logger is not verified.

**Evidence:** `tests/integration/test_spike_redaction.py` (run with `-s` to print the lines).
The connection string had a randomly generated wrong key; logging ran at DEBUG.

Observed: opening and creating a table both failed with `403 Forbidden` /
`AuthorizationFailure` as `OSError`. The key was absent from the log, from stdout/stderr, and
from the unredacted traceback and `repr`; it was checked as base64, as its first and last 16
characters, URL-encoded, as hex and as raw bytes. No `SharedKey <account>:<signature>` header
appeared. No other log line was emitted.

Connection used: `AccountName=devstoreaccount1;AccountKey=<WRONG_KEY>;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1`

The exact lines logged are below. No placeholder was substituted and no `[REDACTED]` marker
appears, because the secret was not in them. The `\u001b[...]` sequences are terminal colour
codes inside delta-rs's own message.

Opening a table:

```json
{"error": "Kernel error -> The operation lacked the necessary privileges to complete for path lake/silver/eia/auth_open/_delta_log/_last_checkpoint\n          \u001b[31m\u21b3\u001b[0m Error performing GET http://127.0.0.1:10000/devstoreaccount1/gridcarbon-it-785dc8265131a2d6/lake/silver/eia/auth_open/_delta_log/_last_checkpoint in 2.7351ms - Server returned non-2xx status code\n           \u001b[31m\u21b3\u001b[0m 403 Forbidden\n            \u001b[31m\u21b3\u001b[0m <?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<Error>\n  <Code>AuthorizationFailure</Code>\n  <Message>Server failed to authenticate the request. Make sure the value of the Authorization header is formed correctly including the signature.\nRequestId:1540ed21-91ce-4386-a315-25e9809f4f61\nTime:2026-12-01T03:05:29.319Z</Message>\n</Error>\n", "error_repr": "OSError('Kernel error -> The operation lacked the necessary privileges to complete for path lake/silver/eia/auth_open/_delta_log/_last_checkpoint\\n          \\x1b[31m\u21b3\\x1b[0m Error performing GET http://127.0.0.1:10000/devstoreaccount1/gridcarbon-it-785dc8265131a2d6/lake/silver/eia/auth_open/_delta_log/_last_checkpoint in 2.7351ms - Server returned non-2xx status code\\n           \\x1b[31m\u21b3\\x1b[0m 403 Forbidden\\n            \\x1b[31m\u21b3\\x1b[0m <?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\\n<Error>\\n  <Code>AuthorizationFailure</Code>\\n  <Message>Server failed to authenticate the request. Make sure the value of the Authorization header is formed correctly including the signature.\\nRequestId:1540ed21-91ce-4386-a315-25e9809f4f61\\nTime:2026-12-01T03:05:29.319Z</Message>\\n</Error>\\n')", "event": "storage authentication failed", "run_id": "spike-auth", "level": "error", "logger": "spike", "timestamp": "2026-12-01T03:05:29.321460Z", "exception": "Traceback (most recent call last):\n  File \"D:\\codes\\project-grid-carbon-lakehouse\\grid-carbon-lakehouse\\tests\\integration\\test_spike_redaction.py\", line 80, in test_authentication_failure_does_not_log_the_key\n    DeltaTable(uri, storage_options=options)\n  File \"D:\\codes\\project-grid-carbon-lakehouse\\grid-carbon-lakehouse\\.venv\\Lib\\site-packages\\deltalake\\table.py\", line 418, in __init__\n    self._table = RawDeltaTable(\n                  ^^^^^^^^^^^^^^\nOSError: Kernel error -> The operation lacked the necessary privileges to complete for path lake/silver/eia/auth_open/_delta_log/_last_checkpoint\n          \u001b[31m\u21b3\u001b[0m Error performing GET http://127.0.0.1:10000/devstoreaccount1/gridcarbon-it-785dc8265131a2d6/lake/silver/eia/auth_open/_delta_log/_last_checkpoint in 2.7351ms - Server returned non-2xx status code\n           \u001b[31m\u21b3\u001b[0m 403 Forbidden\n            \u001b[31m\u21b3\u001b[0m <?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<Error>\n  <Code>AuthorizationFailure</Code>\n  <Message>Server failed to authenticate the request. Make sure the value of the Authorization header is formed correctly including the signature.\nRequestId:1540ed21-91ce-4386-a315-25e9809f4f61\nTime:2026-12-01T03:05:29.319Z</Message>\n</Error>\n"}
```

Creating a table:

```json
{"error": "Generic MicrosoftAzure error\n          \u001b[31m\u21b3\u001b[0m Error performing list request\n           \u001b[31m\u21b3\u001b[0m Error performing GET http://127.0.0.1:10000/devstoreaccount1/gridcarbon-it-785dc8265131a2d6?restype=container&comp=list&prefix=lake%2Fsilver%2Feia%2Fauth_create_new%2F_delta_log%2F in 2.9728ms - Server returned non-2xx status code\n            \u001b[31m\u21b3\u001b[0m 403 Forbidden\n             \u001b[31m\u21b3\u001b[0m <?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<Error>\n  <Code>AuthorizationFailure</Code>\n  <Message>Server failed to authenticate the request. Make sure the value of the Authorization header is formed correctly including the signature.\nRequestId:18e0b07b-69a2-4f87-9169-b1860590d12c\nTime:2026-12-01T03:05:29.443Z</Message>\n</Error>\n", "error_repr": "OSError('Generic MicrosoftAzure error\\n          \\x1b[31m\u21b3\\x1b[0m Error performing list request\\n           \\x1b[31m\u21b3\\x1b[0m Error performing GET http://127.0.0.1:10000/devstoreaccount1/gridcarbon-it-785dc8265131a2d6?restype=container&comp=list&prefix=lake%2Fsilver%2Feia%2Fauth_create_new%2F_delta_log%2F in 2.9728ms - Server returned non-2xx status code\\n            \\x1b[31m\u21b3\\x1b[0m 403 Forbidden\\n             \\x1b[31m\u21b3\\x1b[0m <?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\\n<Error>\\n  <Code>AuthorizationFailure</Code>\\n  <Message>Server failed to authenticate the request. Make sure the value of the Authorization header is formed correctly including the signature.\\nRequestId:18e0b07b-69a2-4f87-9169-b1860590d12c\\nTime:2026-12-01T03:05:29.443Z</Message>\\n</Error>\\n')", "event": "storage authentication failed", "run_id": "spike-auth", "level": "error", "logger": "spike", "timestamp": "2026-12-01T03:05:29.444984Z", "exception": "Traceback (most recent call last):\n  File \"D:\\codes\\project-grid-carbon-lakehouse\\grid-carbon-lakehouse\\tests\\integration\\test_spike_redaction.py\", line 82, in test_authentication_failure_does_not_log_the_key\n    create_table(f\"{uri}_new\", SCHEMA, wrong)\n  File \"D:\\codes\\project-grid-carbon-lakehouse\\grid-carbon-lakehouse\\src\\gridcarbon\\storage.py\", line 153, in create_table\n    return DeltaTable.create(\n           ^^^^^^^^^^^^^^^^^^\n  File \"D:\\codes\\project-grid-carbon-lakehouse\\grid-carbon-lakehouse\\.venv\\Lib\\site-packages\\deltalake\\table.py\", line 545, in create\n    _create_deltalake(\nOSError: Generic MicrosoftAzure error\n          \u001b[31m\u21b3\u001b[0m Error performing list request\n           \u001b[31m\u21b3\u001b[0m Error performing GET http://127.0.0.1:10000/devstoreaccount1/gridcarbon-it-785dc8265131a2d6?restype=container&comp=list&prefix=lake%2Fsilver%2Feia%2Fauth_create_new%2F_delta_log%2F in 2.9728ms - Server returned non-2xx status code\n            \u001b[31m\u21b3\u001b[0m 403 Forbidden\n             \u001b[31m\u21b3\u001b[0m <?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<Error>\n  <Code>AuthorizationFailure</Code>\n  <Message>Server failed to authenticate the request. Make sure the value of the Authorization header is formed correctly including the signature.\nRequestId:18e0b07b-69a2-4f87-9169-b1860590d12c\nTime:2026-12-01T03:05:29.443Z</Message>\n</Error>\n"}
```

Also not covered: SAS and managed-identity authentication, and other failure types (DuckDB setup
errors are in the section above). The error includes the
account name and full request URL, which are not secrets with shared-key authentication.

## Endpoint option — fixed

**Found (2026-11-30):** with `use_emulator=true`, delta-rs 1.7.0 ignored the `endpoint` option
and connected to `127.0.0.1:10000`, or to `AZURITE_BLOB_STORAGE_URL` if set (the variable:
not verified (output not retained)). It went unnoticed
because the configured value equalled the default.

**Fix (2026-12-01):** `delta_storage_options` sets `use_emulator=false` and passes
`BlobEndpoint` as the endpoint, account path included (only a trailing `/` is removed). The
connection string must therefore carry the account path, as the standard Azurite one does.

Removing the option was not enough: the environment variable `AZURE_STORAGE_USE_EMULATOR=true`
turned emulator mode back on (ad-hoc probe, then three failing test cases before the explicit
`false` was added): not verified (output not retained). The explicit value overrides it.

**Evidence:**

- Writes and reads: SQ-1 creates, appends and merges on `az://` with the new options, and the
  Azure SDK client, configured from the same connection string, lists the resulting blobs.
- `tests/integration/test_spike_endpoint.py`: with the connection string pointing at a dead
  port, open, create and append each fail with an error naming that port and account path, and
  not `127.0.0.1:10000`. All three run both with `AZURE_STORAGE_USE_EMULATOR` unset and set to
  `true`.
- Same file: overriding those options with `use_emulator=true` opens the table on
  `127.0.0.1:10000` despite the dead port.

An ad-hoc probe also showed that the environment variables `AZURE_STORAGE_ENDPOINT` and
`AZURITE_BLOB_STORAGE_URL` do not override the `endpoint` option outside emulator mode. Other
`AZURE_*` variables were not checked. This probe is not verified (output not retained).

With delta-rs's default retries, a refused connection took about 25–29 seconds to fail on
Windows: not verified (output not retained). The tests set `max_retries=0`.

## Other observations

- **Windows has no time zone database for Python**, not verified (output not retained). DuckDB
  cannot return a `TIMESTAMPTZ` as a Python `datetime` with `TimeZone='UTC'` (`Install the
  'tzdata' package`), and arro3's `to_pylist()` raised `ZoneInfoNotFoundError` on UTC
  timestamps. The tests read integers instead. **Correction (2026-12-01):** this is the
  behaviour when `tzdata` is absent, which is the case in 001 (no dependency brings it in). 001
  has no test of this Windows behaviour: the spike tests read integers, so they do not depend on
  `tzdata` either way. Runtime code that needs zoned `datetime` values must declare `tzdata`
  itself (a new runtime dependency, not added), not rely on a transitive one.
- `arro3-core` is a transitive dependency; a deltalake upgrade can change or drop it. `src/`
  does not import it. A publish step that reads DuckDB results through arro3 (as SQ-4 does)
  would have to declare it as a direct dependency.
- `create_table` fails if the table exists. Re-runnable pipeline commands will need a
  "create if missing" step that also checks the existing table's protocol (spec 002).
