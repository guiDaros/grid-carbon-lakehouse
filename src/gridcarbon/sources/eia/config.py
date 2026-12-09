"""Typed constants for EIA ingestion (specs/002-eia-ingestion, design.md "Constants").

These are code constants, not environment settings: changing one is a reviewed code
change (design.md, trade-off "Config in code vs env vars"). Secrets and the storage URI
stay in `gridcarbon.config.Settings`.

Durations used for window arithmetic are `timedelta`; durations handed to HTTP or
retry libraries are seconds as `float`.
"""

from collections.abc import Mapping
from datetime import timedelta
from types import MappingProxyType
from typing import Final

# D-1: respondents confirmed in the EIA respondent facet list on 2026-12-04.
RESPONDENTS: Final[tuple[str, ...]] = ("CISO", "ERCO")

# D-3: routes under /v2/electricity/rto/.
REGION_DATA: Final = "region-data"
FUEL_TYPE_DATA: Final = "fuel-type-data"
INTERCHANGE_DATA: Final = "interchange-data"
ROUTES: Final[tuple[str, ...]] = (REGION_DATA, FUEL_TYPE_DATA, INTERCHANGE_DATA)

# D-3, D-10: facets per route, as (filtered by the configured respondents, other key facet).
# `interchange-data` is filtered by `fromba` only (D-10).
ROUTE_FACETS: Final[Mapping[str, tuple[str, str]]] = MappingProxyType(
    {
        REGION_DATA: ("respondent", "type"),
        FUEL_TYPE_DATA: ("respondent", "fueltype"),
        INTERCHANGE_DATA: ("fromba", "toba"),
    }
)

# EIA `period` label format for `frequency=hourly`.
LABEL_FORMAT: Final = "%Y-%m-%dT%H"

# D-16: `region-data` series types.
REALISED_TYPES: Final[tuple[str, ...]] = ("D", "NG")
FORECAST_TYPE: Final = "DF"

# D-9: maximum rows per page.
PAGE_LENGTH: Final = 5000

# D-48 (design choice): most pages of one chunk; 250,000 rows at `PAGE_LENGTH`, far above a
# 7-day chunk, so a larger `total` is a malfunction, not data.
MAX_PAGES: Final = 50

# D-25: minimum interval between request starts, retries included (NFR-1).
MIN_REQUEST_INTERVAL_SECONDS: Final = 1.0

# D-6: attempts in total; exponential backoff with jitter; numeric `Retry-After` cap.
MAX_ATTEMPTS: Final = 5
BACKOFF_MIN_SECONDS: Final = 1.0
BACKOFF_MAX_SECONDS: Final = 60.0
RETRY_AFTER_CAP_SECONDS: Final = 60.0

# Design choice; same value as `gridcarbon.sources.credentials.TIMEOUT_SECONDS`.
REQUEST_TIMEOUT_SECONDS: Final = 30.0

# D-17, D-18: hours re-pulled before a window; `DF` hours requested after a regular run's end.
REPROCESSING_WINDOW: Final = timedelta(hours=72)
FORECAST_HORIZON: Final = timedelta(hours=72)

# D-31: largest chunk of a window. D-29: largest gap a regular run accepts.
CHUNK_SIZE: Final = timedelta(days=7)
MAX_GAP: Final = timedelta(days=7)

# Design choice: attempts for an ops `MERGE` that hits a Delta commit conflict.
OPS_COMMIT_ATTEMPTS: Final = 5

# D-51: largest share of the records read in a (route, chunk) that may be quarantined
# (invalid records and conflicting duplicates); above it the chunk and the run fail.
QUARANTINE_MAX_SHARE: Final = 0.05
