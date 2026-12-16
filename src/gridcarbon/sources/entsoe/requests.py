"""Pure ENTSO-E request parameters, without the security token (specs/003, design.md).

Shared by the client and the fixture recorder. `securityToken` is added only inside the
transport's send call, so parameters built here can be stored and logged. Parameters are
(name, value) pairs, in a fixed order.

Verified by the T4 recorder (2026-12-16; D-32): `periodEnd` is exclusive. `A75` and `A65`
responses are clipped to the requested period; `A44` responses cover every whole local delivery
day that overlaps it, so they reach before `periodStart` and after `periodEnd`. The chunk's
bounds are sent as they are.
"""

from gridcarbon.coverage import require_aligned
from gridcarbon.sources.entsoe.config import PERIOD_FORMAT, Dataset, Zone
from gridcarbon.windows import TimeWindow

Params = tuple[tuple[str, str], ...]


def request_params(dataset: Dataset, zone: Zone, chunk: TimeWindow) -> Params:
    """Parameters of the one request for `dataset` and `zone` over `chunk` (UTC hours)."""
    require_aligned(chunk)
    params: list[tuple[str, str]] = [("documentType", dataset.document_type)]
    if dataset.process_type is not None:
        params.append(("processType", dataset.process_type))
    params += [(name, zone.eic) for name in dataset.domain_params]
    params += dataset.extra
    params += [
        ("periodStart", chunk.start.strftime(PERIOD_FORMAT)),
        ("periodEnd", chunk.end.strftime(PERIOD_FORMAT)),
    ]
    return tuple(params)
