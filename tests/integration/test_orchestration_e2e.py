"""`run hourly`, the reaper and freshness on local lakes and on Azurite (specs/006).

No source is called: on an empty lake every ingest fails while planning.
"""

import json
import logging
from datetime import UTC, datetime, timedelta

import pytest
from deltalake import DeltaTable
from make_silver_lake import Load, write_silver
from typer.testing import CliRunner

from gridcarbon import cli
from gridcarbon.config import Settings
from gridcarbon.coverage import Mode
from gridcarbon.delta_io import read_rows
from gridcarbon.freshness import Status, check_freshness
from gridcarbon.ops import PipelineRun, RunStatus, pipeline_runs_uri, record_run
from gridcarbon.storage import delta_storage_options, is_azure, local_path

pytestmark = pytest.mark.integration

runner = CliRunner()
SECRET = "FAKEKEY0123456789abcdef"  # noqa: S105


@pytest.fixture
def lake(storage_root: str, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> str:
    # One lake per test and root: the Azurite container is shared.
    root = f"{storage_root}/{request.node.originalname}"
    # `Settings` takes a path, not the `file:///` URI it turns it into.
    configured = root if is_azure(root) else str(local_path(root))
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", configured)
    monkeypatch.setenv("EIA_API_KEY", SECRET)
    monkeypatch.setenv("ENTSOE_API_TOKEN", SECRET)
    return root


def rows(root: str, settings: Settings) -> list[dict[str, object]]:
    uri = pipeline_runs_uri(root)
    options = delta_storage_options(uri, settings).get_secret_value()
    return read_rows(DeltaTable(uri, storage_options=options))


def test_run_hourly_records_linked_rows_and_reaps_first(lake: str, settings: Settings) -> None:
    record_run(
        lake,
        settings,
        PipelineRun(
            run_id="killed",
            source="eia",
            command="ingest eia",
            mode=Mode.REGULAR,
            status=RunStatus.RUNNING,
            started_at=datetime.now(UTC) - timedelta(days=1),
        ),
    )
    handlers = list(logging.getLogger().handlers)
    try:
        result = runner.invoke(cli.app, ["run", "hourly"])
    finally:
        logging.getLogger().handlers = handlers

    assert result.exit_code == 1
    key = settings.require_azurite_connection_string().get_secret_value()
    account_key = key.split("AccountKey=")[1].split(";")[0]
    assert account_key not in result.stderr
    assert SECRET not in result.stderr
    assert all(json.loads(line)["run_id"] for line in result.stderr.splitlines())

    stored = rows(lake, settings)
    status = {row["run_id"]: row["status"] for row in stored}
    assert status.pop("killed") == "abandoned"
    assert set(status.values()) == {"failed"}
    (parent,) = [row for row in stored if row["command"] == "run hourly"]
    children = [row for row in stored if row["parent_run_id"] == parent["run_id"]]
    assert sorted(str(row["command"]) for row in children) == [
        "ingest eia",
        "ingest entsoe",
        "ingest openmeteo",
        "publish gold",
    ]


def test_freshness_reads_silver(lake: str, settings: Settings) -> None:
    now = datetime(2026, 12, 28, 12, tzinfo=UTC)
    write_silver(lake, settings, load=[Load("FR", now - timedelta(hours=6), 1.0)])

    def status(at: datetime) -> Status:
        results = check_freshness(lake, settings, now=at)
        (found,) = [r for r in results if (r.dataset, r.zone) == ("actual_load", "FR")]
        return found.status

    assert status(now) is Status.FRESH
    assert status(now + timedelta(microseconds=1)) is Status.STALE
