# ADR-0014: Single-flight lock (OS file lock locally, blob lease on Azure, no fencing)

- **Status:** Accepted — tested locally (Windows, Linux) and on Azurite; ADLS not yet tested
- **Date:** 2026-12-28

## Context
The pipeline runs every hour, and a person can start an ingest, a publish or a backfill at any time. Delta's optimistic commits do not stop two commands from doing the same work at once, and the stale-run reaper (spec 006) needs to know that no other command is running. Processes get killed (job timeouts, `SIGKILL`), so a lock must free itself without anyone deleting a file.

## Decision
One lock per lake, at `<root>/ops/run.lock`, held by every writing command. A second command fails at once (exit 3); nothing waits or queues.

- **Local root:** an OS lock on the file (`flock`, `msvcrt.locking`). The kernel frees it when the process ends, so there is no timeout.
- **`az://` root:** a lease on the blob, **60 s**, renewed every **20 s** by a thread. A killed holder blocks others for at most 60 s. SDK retries are off for the lease calls, so they cannot outlast it.
- **No fencing:** Delta writes do not check the lease. A holder that loses it finishes the step it is in, starts no further step and exits 1.

> **Note, 2026-12-28 (spec 006, D-27):** one write happens without the lock. A refused `run hourly` adds its refusal to the contention count in `ops/alerts` and may send the alert. It is a `MERGE` of one key; a conflict that outlasts the retries is dropped and logged, and the exit code stays 3. The worst case is a duplicate message.

## Residual risk on a lost lease, and why it is accepted
A lease is lost only if the storage is unreachable, or the process stalls, for longer than it lasts. Until the old holder's step ends, a second command can then write the same tables. What limits the damage:

- Silver, gold, watermarks and `ops` tables are written by `MERGE` on natural keys, so repeating a write adds no duplicates.
- Delta commits are optimistic: two `MERGE`s that touch the same key conflict and one raises (specs/002 D-52). Writes to different keys can both commit, which is correct for them.
- Watermarks only move forward.
- Bronze is append-only, so an overlap adds payload rows and loses none.

What it does **not** cover: there is no transaction over tables, and a late writer that opens a table after the newer commit sees no conflict. It can put an older value back in silver or gold, and the old holder's gold publish can delete rows of its window that its build lacks. The next run over those hours corrects both, from bronze or the source. For one hourly batch job with no consumer that acts within the hour, that is acceptable.

## Alternatives considered
| Option | Why not |
|---|---|
| Fencing tokens checked at every commit | delta-rs has no hook to check a lease in the commit; a check before it still races |
| A lock row in a Delta table | Needs its own expiry, clock and heartbeat; the reaper's problem again |
| A lock file created with `O_EXCL` and an expiry | A killed process leaves it; clocks and timeouts to tune |
| Infinite blob lease | A killed holder blocks every run until someone breaks the lease by hand |
| No lock, rely on Delta conflicts | Overlapping backfills do double work and fail late; the reaper could close a live run |
| A database or queue (Postgres, Service Bus) | A new always-on service for one mutex (ADR-0010) |

## Consequences
**Positive:** no new service; nothing to clean up after a crash; a simple rule for the reaper.
**Negative:** exclusivity on Azure is strong but not absolute; two locking mechanisms to test; `azure-storage-blob` is a runtime dependency; a long backfill blocks the scheduled runs (alerted after 3 refusals, spec 006).

## Revisit when
Runs can overlap by design (parallel zones, a second writer), a consumer acts on gold within minutes of publication, or a lost lease is seen in the logs (`run lock lost`).
