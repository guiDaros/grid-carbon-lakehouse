"""Open-Meteo constants and request building (specs/004, T2, D-1 to D-3, AC-1, AC-6)."""

from datetime import UTC, datetime

import pytest

from gridcarbon.coverage import MisalignedBoundError, Mode
from gridcarbon.sources.openmeteo.config import ZONES
from gridcarbon.sources.openmeteo.requests import data_url, request_params
from gridcarbon.windows import TimeWindow

CHUNK = TimeWindow(datetime(2026, 12, 1, 5, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC))


def test_the_zones_and_points_of_d1() -> None:
    assert [(zone.name, zone.latitude, zone.longitude) for zone in ZONES] == [
        ("CISO", "35.37", "-119.02"),
        ("ERCO", "31.55", "-97.15"),
        ("DE-LU", "51.31", "9.49"),
        ("FR", "47.90", "1.90"),
        ("ES", "39.86", "-4.03"),
    ]


def test_hosts_per_mode() -> None:
    assert data_url(Mode.REGULAR) == "https://api.open-meteo.com/v1/forecast"
    assert data_url(Mode.BACKFILL) == "https://historical-forecast-api.open-meteo.com/v1/forecast"


def test_parameters_of_one_request() -> None:
    assert request_params(ZONES[2], CHUNK) == (
        ("latitude", "51.31"),
        ("longitude", "9.49"),
        (
            "hourly",
            "temperature_2m,wind_speed_10m,wind_speed_100m,shortwave_radiation,cloud_cover",
        ),
        ("wind_speed_unit", "ms"),
        ("timezone", "GMT"),
        ("start_hour", "2026-12-01T05:00"),
        ("end_hour", "2026-12-02T00:00"),
    )


def test_a_chunk_off_the_hour_is_refused() -> None:
    off = TimeWindow(CHUNK.start.replace(minute=30), CHUNK.end)

    with pytest.raises(MisalignedBoundError):
        request_params(ZONES[0], off)
