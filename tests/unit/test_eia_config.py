"""EIA constants match design.md "Constants" (specs/002-eia-ingestion, T1)."""

from datetime import timedelta

import pytest

from gridcarbon import ops
from gridcarbon.sources import transport
from gridcarbon.sources.eia import config


def test_respondents() -> None:
    assert config.RESPONDENTS == ("CISO", "ERCO")


def test_routes_and_facets() -> None:
    assert config.ROUTES == ("region-data", "fuel-type-data", "interchange-data")
    assert dict(config.ROUTE_FACETS) == {
        "region-data": ("respondent", "type"),
        "fuel-type-data": ("respondent", "fueltype"),
        "interchange-data": ("fromba", "toba"),
    }


def test_route_facets_cannot_be_changed_at_runtime() -> None:
    with pytest.raises(TypeError):
        config.ROUTE_FACETS["retail-sales"] = ("respondent", "type")  # type: ignore[index]


def test_label_format() -> None:
    assert config.LABEL_FORMAT == "%Y-%m-%dT%H"


def test_series_types() -> None:
    assert config.REALISED_TYPES == ("D", "NG")
    assert config.FORECAST_TYPE == "DF"
    assert config.FORECAST_TYPE not in config.REALISED_TYPES


def test_http_limits() -> None:
    assert config.PAGE_LENGTH == 5000
    assert config.MAX_PAGES == 50
    assert config.MIN_REQUEST_INTERVAL_SECONDS == 1.0
    assert transport.REQUEST_TIMEOUT_SECONDS == 30.0


def test_retry_policy() -> None:
    assert transport.MAX_ATTEMPTS == 5
    assert transport.BACKOFF_MIN_SECONDS == 1.0
    assert transport.BACKOFF_MAX_SECONDS == 60.0
    assert transport.RETRY_AFTER_CAP_SECONDS == 60.0


def test_windows() -> None:
    windows = (config.REPROCESSING_WINDOW, config.FORECAST_HORIZON)
    assert windows == (timedelta(hours=72), timedelta(hours=72))
    chunking = (config.CHUNK_SIZE, config.MAX_GAP)
    assert chunking == (timedelta(days=7), timedelta(days=7))


def test_ops_commit_attempts() -> None:
    assert ops.OPS_COMMIT_ATTEMPTS == 5
