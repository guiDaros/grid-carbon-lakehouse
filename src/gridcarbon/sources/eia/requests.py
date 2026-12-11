"""Pure EIA request parameters, without the API key (specs/002, design.md "HTTP client").

Shared by the client and the fixture recorder. `api_key` is added only at send time, so
parameters built here can be stored and logged. Parameters are (name, value) pairs because
names repeat.

The sort syntax and the `respondent`, `type` and `fromba` facet filters were verified by the
recorded fixtures; `facets[fueltype][]` is not verified, as it was never sent (`docs/sources.md`,
"Recorder run (spec 002, T4)").
"""

from typing import Final

from gridcarbon.coverage import Stream
from gridcarbon.sources.eia.config import (
    FORECAST_TYPE,
    PAGE_LENGTH,
    REALISED_TYPES,
    REGION_DATA,
    RESPONDENTS,
    ROUTE_FACETS,
)
from gridcarbon.sources.eia.planner import request_labels
from gridcarbon.windows import TimeWindow

Params = tuple[tuple[str, str], ...]

_BASE_URL: Final = "https://api.eia.gov/v2/electricity/rto"


def data_url(route: str) -> str:
    return f"{_BASE_URL}/{route}/data/"


def request_params(
    stream: Stream, window: TimeWindow, *, offset: int = 0, length: int = PAGE_LENGTH
) -> Params:
    """One page of one stream over `window` (a chunk, in hour starts).

    The configured respondents filter `respondent`, or `fromba` only for `interchange-data`
    (D-10). `DF` is a stream of its own (D-18). Rows are sorted by `period`, then by the
    route's facets (D-24).
    """
    if stream.forecast and stream.route != REGION_DATA:
        raise ValueError("only region-data has a forecast stream")
    if offset < 0 or not 1 <= length <= PAGE_LENGTH:
        raise ValueError(f"offset must be >= 0 and length between 1 and {PAGE_LENGTH}")

    respondent_facet, series_facet = ROUTE_FACETS[stream.route]
    start, end = request_labels(window)

    params = [("frequency", "hourly"), ("data[0]", "value")]
    params += [(f"facets[{respondent_facet}][]", respondent) for respondent in RESPONDENTS]
    if stream.route == REGION_DATA:
        types = (FORECAST_TYPE,) if stream.forecast else REALISED_TYPES
        params += [(f"facets[{series_facet}][]", series_type) for series_type in types]
    params += [("start", start), ("end", end)]
    for index, column in enumerate(("period", respondent_facet, series_facet)):
        params += [(f"sort[{index}][column]", column), (f"sort[{index}][direction]", "asc")]
    params += [("offset", str(offset)), ("length", str(length))]
    return tuple(params)
