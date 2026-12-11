"""Quarantine records, table, deduplication, `MERGE` and the D-51 guard (specs/002, 003 D-14).

Moved from `sources/eia/parser.py`, `writers.py` and `config.py`. `D-n` refers to
`specs/002-eia-ingestion/requirements.md`. Which table a source quarantines into
(`quarantine_uri`, `open_quarantine`) stays with the source.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from fractions import Fraction
from typing import Final, Literal

from arro3.core import Table
from deltalake import DeltaTable, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import aware_utc, longs, strings, table_from, timestamps
from gridcarbon.delta_io import MergeCounts, merge

Reason = Literal["invalid_record", "conflicting_duplicate"]

# D-51: largest share of the records read in a (route, chunk) that may be quarantined
# (invalid records and conflicting duplicates); above it the chunk and the run fail.
QUARANTINE_MAX_SHARE: Final = 0.05

QUARANTINE_KEYS: Final[tuple[str, ...]] = ("route", "record_hash")


def _string(name: str, *, nullable: bool = False) -> DeltaField:
    return DeltaField(name, PrimitiveType("string"), nullable=nullable)


QUARANTINE_SCHEMA: Final = Schema(
    [
        _string("route"),
        _string("record_hash"),
        _string("record"),
        _string("reason"),
        _string("detail", nullable=True),
        _string("run_id"),
        _string("payload_hash"),
        DeltaField("page_offset", PrimitiveType("long"), nullable=False),
        DeltaField("quarantined_at", PrimitiveType("timestamp"), nullable=False),
    ]
)


@dataclass(frozen=True)
class QuarantineRecord:
    """A row that must not reach silver. T7 adds `run_id` and `quarantined_at`.

    `detail` holds field names and error types only (never input values), or `None`.
    `payload_hash` and `page_offset` locate the bronze page the record came from.
    """

    route: str
    record_hash: str
    record: str
    reason: Reason
    detail: str | None
    payload_hash: str
    page_offset: int


class QuarantineShareError(Exception):
    """Too large a share of a chunk was quarantined (D-51, AC-28).

    Holds the route and the counts only, never a record.
    """

    def __init__(self, route: str, rows_read: int, quarantined: int) -> None:
        percent = 100 * quarantined / rows_read
        super().__init__(
            f"{route}: {quarantined} of {rows_read} records read were quarantined "
            f"({percent:.1f}%), above the {QUARANTINE_MAX_SHARE:.0%} limit"
        )
        self.route = route
        self.rows_read = rows_read
        self.quarantined = quarantined


def check_quarantine_share(route: str, rows_read: int, quarantined: int) -> None:
    """Raise `QuarantineShareError` if `quarantined` is above `QUARANTINE_MAX_SHARE` of `rows_read`.

    Pure. `quarantined` is the number of quarantine records the parser returned (invalid
    records and conflicting duplicates), before the D-41 deduplication. Exactly at the limit
    passes; zero rows read passes. The comparison is exact (a `Fraction` of the constant's
    decimal text), because `0.05 * 60` is not exactly 3 in floating point.
    """
    if rows_read < 0 or quarantined < 0:
        raise ValueError("counts must not be negative")
    if quarantined > Fraction(str(QUARANTINE_MAX_SHARE)) * rows_read:
        raise QuarantineShareError(route, rows_read, quarantined)


def deduplicate_quarantine(records: Sequence[QuarantineRecord]) -> list[QuarantineRecord]:
    """Keep the first record of each (`route`, `record_hash`), in input order (D-41).

    The same invalid record can come from two pages, or twice from one page; `merge`
    refuses a source that repeats its key (D-40).
    """
    first: dict[tuple[str, str], QuarantineRecord] = {}
    for record in records:
        first.setdefault((record.route, record.record_hash), record)
    return list(first.values())


def quarantine_table(
    records: Sequence[QuarantineRecord], run_id: str, quarantined_at: datetime
) -> Table:
    """The quarantine rows for `records`, as given (no deduplication); pure."""
    aware_utc("quarantined_at", quarantined_at)
    count = len(records)
    columns = [
        strings([r.route for r in records]),
        strings([r.record_hash for r in records]),
        strings([r.record for r in records]),
        strings([r.reason for r in records]),
        strings([r.detail for r in records]),
        strings([run_id] * count),
        strings([r.payload_hash for r in records]),
        longs([r.page_offset for r in records]),
        timestamps([quarantined_at] * count),
    ]
    return table_from(QUARANTINE_SCHEMA, columns)


def merge_quarantine(
    table: DeltaTable,
    records: Sequence[QuarantineRecord],
    run_id: str,
    quarantined_at: datetime,
) -> MergeCounts:
    """Insert the records not yet in quarantine; known (`route`, `record_hash`) stay as they are.

    `run_id` and `quarantined_at` are those of the first run that saw a record. Nothing is
    written, and no commit added, when `records` is empty or all are known.
    """
    unique = deduplicate_quarantine(records)
    if not unique:
        return MergeCounts(source_rows=0, inserted=0, updated=0)
    return merge(table, quarantine_table(unique, run_id, quarantined_at), QUARANTINE_KEYS)
