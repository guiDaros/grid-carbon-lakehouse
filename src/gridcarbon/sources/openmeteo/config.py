"""Typed constants for Open-Meteo ingestion (specs/004, design.md "Constants").

Code constants, not environment settings: changing one is a reviewed code change. There is no
API key (D-12). `D-n` refers to `specs/004-openmeteo-ingestion/requirements.md`.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Final


@dataclass(frozen=True)
class Zone:
    """A zone and its one representative point (D-1)."""

    name: str
    latitude: str  # text, so that the request and bronze `params` are exactly these digits
    longitude: str


@dataclass(frozen=True)
class Variable:
    """An hourly variable, the unit string expected for it and its accepted range (D-2)."""

    name: str
    unit: str
    minimum: float
    maximum: float


# D-1: a design choice, not measured centroids. Run order.
ZONES: Final[tuple[Zone, ...]] = (
    Zone("CISO", "35.37", "-119.02"),
    Zone("ERCO", "31.55", "-97.15"),
    Zone("DE-LU", "51.31", "9.49"),
    Zone("FR", "47.90", "1.90"),
    Zone("ES", "39.86", "-4.03"),
)

# D-7: the only dataset; `route` of bronze, quarantine and watermarks.
WEATHER_HOURLY: Final = "weather_hourly"

# D-9: a mean over the preceding hour. The others are instant values.
RADIATION: Final = "shortwave_radiation"

# D-2; units and ranges confirmed against the recorder run (`docs/sources.md`). The ranges are
# sanity limits, not climate records.
VARIABLES: Final[tuple[Variable, ...]] = (
    Variable("temperature_2m", "°C", -90.0, 60.0),
    Variable("wind_speed_10m", "m/s", 0.0, 150.0),
    Variable("wind_speed_100m", "m/s", 0.0, 150.0),
    Variable(RADIATION, "W/m²", 0.0, 1500.0),
    Variable("cloud_cover", "%", 0.0, 100.0),
)
VARIABLE_NAMES: Final[tuple[str, ...]] = tuple(v.name for v in VARIABLES)
EXPECTED_UNITS: Final[Mapping[str, str]] = MappingProxyType({v.name: v.unit for v in VARIABLES})

# D-3: same path, parameters and response format on both hosts.
FORECAST_URL: Final = "https://api.open-meteo.com/v1/forecast"
HISTORICAL_FORECAST_URL: Final = "https://historical-forecast-api.open-meteo.com/v1/forecast"

# Request format of `start_hour` / `end_hour`, and of the response's `hourly.time`.
HOUR_FORMAT: Final = "%Y-%m-%dT%H:%M"

# D-13, NFR-1: minimum interval between request starts, retries included.
MIN_REQUEST_INTERVAL_SECONDS: Final = 1.0

# D-6, D-3: hours re-pulled before a window; forecast hours requested after a regular run's end.
REPROCESSING_WINDOW: Final = timedelta(hours=72)
FORECAST_HORIZON: Final = timedelta(hours=48)

# D-23 (amended): the earliest `--start` a backfill accepts; all five variables exist for every
# zone from then.
EARLIEST_START: Final = datetime(2022, 1, 1, tzinfo=UTC)

# FR-5: largest backfill chunk. D-6: largest gap a regular run accepts.
CHUNK_SIZE: Final = timedelta(days=7)
MAX_GAP: Final = timedelta(days=7)
