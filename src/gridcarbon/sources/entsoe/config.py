"""Typed constants for ENTSO-E ingestion (specs/003-entsoe-ingestion, design.md "Constants").

Code constants, not environment settings: changing one is a reviewed code change. The security
token and the storage URI stay in `gridcarbon.config.Settings`. `D-n` refers to
`specs/003-entsoe-ingestion/requirements.md`.

PROVISIONAL, NOT VERIFIED: every EIC code, `processType`, domain parameter name and extra
parameter below comes from general knowledge; no source in this repository confirms it, except
`outBiddingZone_Domain` for `A65`, verified for the Netherlands only (`docs/sources.md`, ENTSO-E,
"Verified request"). The T4 recorder run settles each one (OQ-1, OQ-7): a wrong EIC code may
return "no matching data" instead of an error, so each pair must return real data there.
"""

from dataclasses import dataclass
from datetime import timedelta
from typing import Final

from gridcarbon.coverage import Stream

SOURCE: Final = "entsoe"

# PROVISIONAL (OQ-1): the host and path are from general knowledge; T4 confirms them.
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


# D-1. PROVISIONAL (OQ-1): EIC codes from general knowledge, not verified. Run order.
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
# PROVISIONAL (OQ-1): `processType` and domain parameter names are not verified, except
# `outBiddingZone_Domain` for `A65` (Netherlands). `A44` has no `processType` in this design.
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

# D-13: minimum interval between request starts, retries included (NFR-1).
MIN_REQUEST_INTERVAL_SECONDS: Final = 1.0

# D-6, D-7: hours re-pulled before a window; largest gap a regular run accepts.
REPROCESSING_WINDOW: Final = timedelta(hours=72)
MAX_GAP: Final = timedelta(days=7)

# FR-5, D-26: largest chunk of a window.
CHUNK_SIZE: Final = timedelta(days=7)

# D-16: `A44` hours requested after a regular run's end.
DAY_AHEAD_HORIZON: Final = timedelta(hours=48)
