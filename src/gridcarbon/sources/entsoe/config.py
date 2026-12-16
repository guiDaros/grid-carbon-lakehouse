"""Typed constants for ENTSO-E ingestion (specs/003-entsoe-ingestion, design.md "Constants").

Code constants, not environment settings: changing one is a reviewed code change. The security
token and the storage URI stay in `gridcarbon.config.Settings`. `D-n` refers to
`specs/003-entsoe-ingestion/requirements.md`.

VERIFIED by the T4 recorder run of 2026-12-16 (OQ-1, OQ-7; D-28, `docs/sources.md`, "ENTSO-E
recorder run"): every EIC code, `processType`, domain parameter, extra parameter and the base URL
below was accepted and returned data for all nine (dataset, zone) pairs; the cases are
`tests/fixtures/entsoe/<dataset>_<zone>`. No value needed correcting. What the evidence does not
prove: that a code is the only one that works, or that a *wrong* code fails: an unknown EIC code
returns "no matching data" with HTTP 200, like a real gap (D-30).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from types import MappingProxyType
from typing import Final

from gridcarbon.coverage import Stream

SOURCE: Final = "entsoe"

# Verified: all recorded requests (T4, 2026-12-16) went here and returned HTTP 200.
BASE_URL: Final = "https://web-api.tp.entsoe.eu/api"

# The name of the query parameter that carries the token. The transport adds it at send time;
# no request parameter built in this package ever holds it (D-12).
TOKEN_PARAM: Final = "securityToken"  # noqa: S105 - a parameter name, not a secret

# `periodStart` / `periodEnd` format: UTC, minutes resolution (design.md "Requests").
PERIOD_FORMAT: Final = "%Y%m%d%H%M"


@dataclass(frozen=True)
class Zone:
    """A bidding zone. `name` is the watermark respondent and silver key; `eic` is sent."""

    name: str
    eic: str


# D-1, D-28. Verified: each code returned data for all three datasets, and the response names the
# same code in its domain elements. Run order.
ZONES: Final[tuple[Zone, ...]] = (
    Zone("DE-LU", "10Y1001A1001A82H"),
    Zone("FR", "10YFR-RTE------C"),
    Zone("ES", "10YES-REE------0"),
)


@dataclass(frozen=True)
class Dataset:
    """One document type. `name` is the bronze / silver / watermark route.

    `domain_params` each receive the zone's EIC. `extra` are fixed pairs sent as they are.
    """

    name: str
    document_type: str
    process_type: str | None
    domain_params: tuple[str, ...]
    extra: tuple[tuple[str, str], ...] = ()

    @property
    def stream(self) -> Stream:
        """The `ops.advance_watermarks` stream: route = dataset, never a forecast stream."""
        return Stream(self.name, forecast=False)


ACTUAL_LOAD: Final = "actual_load"
GENERATION_BY_TYPE: Final = "generation_by_type"
DAY_AHEAD_PRICE: Final = "day_ahead_price"

# D-2. Run order (design.md "Flow").
# Verified (D-28): `A75` with `in_Domain` alone returns the generation series (in domain) and the
# consumption series (out domain, e.g. pumped storage) of the zone. `A65` takes
# `outBiddingZone_Domain`. `A44` takes `in_Domain` and `out_Domain` with the same code and
# `contract_MarketAgreement.type=A01`, and no `processType`.
DATASETS: Final[tuple[Dataset, ...]] = (
    Dataset(ACTUAL_LOAD, "A65", "A16", ("outBiddingZone_Domain",)),
    Dataset(GENERATION_BY_TYPE, "A75", "A16", ("in_Domain",)),
    Dataset(
        DAY_AHEAD_PRICE,
        "A44",
        None,
        ("in_Domain", "out_Domain"),
        (("contract_MarketAgreement.type", "A01"),),
    ),
)

# Period resolutions the parser accepts (D-9, D-18). Observed: `PT15M` for every dataset and zone
# in December 2026, and `PT60M` for day-ahead prices before 2025-10-01 (D-29).
RESOLUTIONS: Final[Mapping[str, timedelta]] = MappingProxyType(
    {
        "PT15M": timedelta(minutes=15),
        "PT30M": timedelta(minutes=30),
        "PT60M": timedelta(hours=1),
    }
)

# D-13: minimum interval between request starts, retries included (NFR-1).
MIN_REQUEST_INTERVAL_SECONDS: Final = 1.0

# D-6, D-7: hours re-pulled before a window; largest gap a regular run accepts.
REPROCESSING_WINDOW: Final = timedelta(hours=72)
MAX_GAP: Final = timedelta(days=7)

# FR-5, D-26: largest chunk of a window.
CHUNK_SIZE: Final = timedelta(days=7)

# D-16: `A44` hours requested after a regular run's end.
DAY_AHEAD_HORIZON: Final = timedelta(hours=48)
