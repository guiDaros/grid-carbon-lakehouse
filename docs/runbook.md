# Runbook

Manual procedures. Short on purpose: each one says what you see, what to check and what to do.

## ENTSO-E: a long upstream outage blocks a watermark

Spec 003, D-17, D-24, FR-18. There is no coverage override in 003 (an audited one is in the README "Future" list), so for the longest outages there is no fix from the CLI (section 3).

### What you see

A regular run (`gridcarbon ingest entsoe`) exits 1 with one of:

- `no data for <dataset>/<zone>, ...`: a pair had no data over its whole window.
- `coverage ends at <time>, <gap> before <time>, more than 7 days; run a backfill with --start <time>`: the oldest watermark of the nine pairs is more than 7 days behind.

Every run after that fails the same way, even though the other pairs are fine. One stuck pair blocks the regular run for all nine (the start is the minimum coverage), and a pair with persistent no data makes every regular run fail at the end.

### Why it sticks

A watermark means "contiguously covered up to" (ADR-0005). A chunk that has no data never advances it. A later chunk that starts after the watermark plus 1 hour is disjoint: its rows are written, the watermark stays. A chunk is at most 7 days. So an outage that covers a whole chunk starting at the watermark plus 1 hour cannot be crossed by the CLI, and the regular run keeps asking for the same window until the 7-day gap rule stops it.

### 1. Rule out a wrong code or a local fault

The same HTTP 200 + code 999 answer means both "no data" and "unknown EIC code" (D-30). Before treating it as an outage:

- Look at the log of the failing run: which dataset and zone are named? Did the other zones of that dataset return data?
- Check `ENTSOE_API_TOKEN` and run `gridcarbon check-credentials` (exit 1 if a source fails).
- Look at the zone and dataset on the ENTSO-E Transparency Platform website for the same period. Wait if the data is not there either: an outage ends by itself.

Nothing below helps if the upstream has no data yet.

### 2. Data is back, and some of it lies within 7 days of the watermark: backfill

Read `covered_through` of the stuck pair in `ops/watermarks` (`source = 'entsoe'`, `route` = dataset, `respondent` = zone). A backfill pads its start by 72 hours, so to make the first chunk start exactly at the watermark plus 1 hour and reach 7 days, use `--start` = `covered_through` + 73 hours:

```bash
uv run gridcarbon ingest entsoe --start <covered_through + 73 h>Z --end <an hour not after the current hour>Z
```

(Exact hours, UTC, `[start, end)`; `--end` after the current hour is refused.) The first chunk is contiguous with the watermark. If it holds any data, the watermark moves to the end of that chunk, clipped to `--end`, minus 1 hour. Repeat with the next window while it is still behind, then run the regular command again.

What this accepts: the hours of the outage inside that chunk are marked covered although they have no rows (partial lag inside a window with data is accepted, D-17). Silver does not invent values for them.

A backfill with a pair that still has no data succeeds, writes nothing and notes the pair under `empty_zones` in `ops.pipeline_runs.route_counts` (D-35). Check that field after every backfill.

### 3. No data within 7 days of the watermark: the CLI cannot cross it

**Today the CLI cannot cross a no-data gap of 7 days or more.** If the first chunk after the watermark (at most 7 days from `covered_through` plus 1 hour) is empty, no `--start` and `--end` can move the watermark: a later chunk is disjoint, and the first one has no data. 003 has no command for this case, and this runbook gives no way to edit the watermark by hand. The safe options are:

- **Wait** until the source publishes the missing hours, then follow section 2. A chunk that starts at the watermark plus 1 hour and holds any data advances it.
- **Use a backfill whose window has data**, as in section 2, if some hour within 7 days of the watermark has data after all (late publication).
- **The audited coverage override**, listed under "Future" in the README. It does not exist yet; until it does, a pair stuck on a gap this long stays stuck, and the regular run fails for all nine pairs.

The data after the gap is not lost: a backfill of a window after the gap writes bronze and silver for it, and leaves the watermark where it is (the chunk is disjoint; a warning logs both values).

## Gold: `publish gold` failed

`ops.pipeline_runs` has the failed row; the log line `publish gold failed` names the error.

| `error_type` | What was written | What to do |
|---|---|---|
| `MissingSilverTableError` | nothing | Ingest the named source (a backfill creates its tables) |
| `DbtBuildError` | nothing | The log names the failed models and tests, and any unmapped code. A new code needs a row in `dbt/seeds/source_codes.csv` (and a spec change) |
| `GoldSchemaError` | nothing | A model and `gridcarbon.gold.schemas` disagree: a code defect |
| `TableMismatchError` | nothing | A gold table on disk has another schema. Gold is derived from silver: delete that table's directory under `gold/` and publish **without** `--start` / `--end` |
| anything else | possibly some tables | There is no transaction over tables. Run the same command again |

## `run hourly` and the run lock (spec 006)

| What you see | What it means | What to do |
|---|---|---|
| exit 3, `holds the run lock` | Another `run hourly`, ingest, publish or reap is running on this lake | Wait. Do not delete `ops/run.lock`: a local lock frees itself when its process ends, a lease on `az://` within 60 s of it |
| exit 1, `failed steps: ...` | The named steps failed; the others ran | Read the step's row (`parent_run_id` = the hourly `run_id`) and its log line, then fix as for that command |
| every ingest fails with `PlanError` on a new lake | A regular run needs watermarks | Backfill each source once |
| `run lock lost` | The storage was unreachable for longer than the lease | Check that no other run overlapped, then run again |
| a row left `running` | The process was killed | Nothing: the next `run hourly` marks it `abandoned` once it is 2 hours old. By hand: `gridcarbon ops reap-stale-runs` |

## Local Airflow (spec 006)

| Task | How |
|---|---|
| Start / stop | `make up` / `make down`, or `uv run python scripts/local_airflow.py up` / `down`. `down` keeps the lake (volume `azurite-data`), not Airflow's run history or task logs |
| Delete the local lake | `make clean`, or `uv run python scripts/local_airflow.py clean`: `down`, then removes the demo's volumes. Not reversible |
| Schedule it | Unpause `gridcarbon_hourly` in the UI (http://localhost:8080); runs start at minute 17 |
| Trigger once | The play button in the UI, or `docker compose --env-file /dev/null exec airflow airflow dags trigger gridcarbon_hourly` (the DAG must be unpaused) |
| Read a task's log | UI: the run, task `run_hourly`, Logs. Files: `/opt/airflow/logs/dag_id=gridcarbon_hourly/` in the `airflow` container |
| Task **skipped** | Exit 3: another command held the run lock. Not a failure; the next hour runs. Airflow shows the DAG run itself as successful |
| Task **failed** | A step failed (exit 1), the run was interrupted, or it passed the 50 minute timeout. The log names the step; then "`run hourly` and the run lock" above. There are no retries |
| Run a command by hand | `docker compose --env-file /dev/null exec airflow /opt/gridcarbon/bin/gridcarbon ops check-freshness` |
| New keys or code | Export the keys and run `up` again: it rebuilds and recreates the container |

Always pass `--env-file /dev/null` to Compose (PowerShell: `--env-file NUL`), so that it never reads `.env`. A green task does not mean fresh data: `run hourly` exits 0 when a series is stale. Stale series are alerted if a webhook is set, and `ops check-freshness` (exit 4) lists them. Every `run hourly` also logs one `series freshness` line per series (status, lag, limit), webhook or not.

`AZURITE_BLOB_STORAGE_URL` (set in `docker-compose.yml`) is for local Azurite only: it tells DuckDB's delta reader where the emulator is. ADLS does not use it, and it is not set in the cloud.

The image holds DuckDB's extensions; after a DuckDB upgrade in `uv.lock`, run `up` again to rebuild it.

## A series is not fresh

`gridcarbon ops check-freshness` exits 4 and prints each series. `no_data`: nothing was ever stored for it, or for weather no coverage watermark. `stale`: look at the last runs of that source, then at the source itself (for ENTSO-E, the section above). An `eia/interchange_hourly` lag over 60 h is urgent: past 72 h the data leaves the re-pull window and needs a backfill (006 OQ-1). For `day_ahead_price` the rule is a lead: it is stale when fewer than 6 h of published prices remain ahead.

## Alerts (spec 006)

Set `GRIDCARBON_ALERT_WEBHOOK_URL` to a Discord webhook URL. It is a secret. Check it with `gridcarbon ops send-test-alert` (exit 0 also when unset: read the log).

| Message | Meaning | What to do |
|---|---|---|
| `series: ingest ...` or `publish gold`, `status: failed` | A step of `run hourly` failed | Read its row in `ops/pipeline_runs` by the run id, then as above |
| `status: stale` or `no_data` | A series is not fresh | "A series is not fresh" |
| `status: abandoned` (with `+N child runs`: its steps) | A run was killed before it could record its end | Find why (timeout, memory); the next run does the work again |
| `series: run lock`, `status: contended` | 3 hourly runs in a row found the lock held | Look for a long backfill or a hung process |
| `series: check freshness`, `status: failed` | The freshness check itself broke: freshness is not being watched | Run `gridcarbon ops check-freshness` |

The series that change in one run share one message (`freshness | N series`, one line each, `+N more` past 2000 characters; `ops/alerts` has them all). An open condition is repeated every 24 h and followed by `RESOLVED`. `eia/interchange_hourly` may alert and resolve daily (006 D-30). If messages stop arriving, look for `alert not sent` or `alerting failed` in the logs and `send_error` in `ops/alerts`. No message arrives if the scheduled job itself does not run.
