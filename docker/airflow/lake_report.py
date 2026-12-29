"""Print what `make demo` shows of the lake: the last hourly run and gold row counts (D-39).

Run in the Airflow container by gridcarbon's Python. Counts, statuses and times only, never a
data value (licence, specs/003 D-27).
"""

from collections import Counter

from deltalake import DeltaTable

from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import read_rows
from gridcarbon.gold.schemas import GOLD_TABLES
from gridcarbon.ops import pipeline_runs_uri
from gridcarbon.storage import Layer, delta_storage_options, table_uri


def _rows(uri: str, settings: Settings) -> list[dict[str, object]]:
    options = delta_storage_options(uri, settings).get_secret_value()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return []
    return read_rows(DeltaTable(uri, storage_options=options))


def main() -> None:
    settings = load_settings()
    root = settings.require_storage_uri()

    runs = _rows(pipeline_runs_uri(root), settings)
    hourly = sorted(
        (run for run in runs if run["command"] == "run hourly"),
        key=lambda run: str(run["started_at"]),
    )
    print("last hourly run:")
    if not hourly:
        print("  none")
    else:
        parent = hourly[-1]
        steps = sorted(
            (run for run in runs if run["parent_run_id"] == parent["run_id"]),
            key=lambda run: str(run["started_at"]),
        )
        for run in [parent, *steps]:
            print(
                f"  {run['command']}: {run['status']}"
                f" (started {run['started_at']}, finished {run['finished_at']})"
            )

    print("gold rows:")
    for table in GOLD_TABLES:
        rows = _rows(table_uri(root, Layer.GOLD, None, table.name), settings)
        zones = Counter(str(row["zone"]) for row in rows if "zone" in row)
        by_zone = ", ".join(f"{zone}={count}" for zone, count in sorted(zones.items()))
        print(f"  {table.name}: {len(rows)}" + (f" ({by_zone})" if by_zone else ""))


if __name__ == "__main__":
    main()
