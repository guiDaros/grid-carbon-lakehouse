"""The bronze table layout shared by every source (specs/004, D-15).

Moved unchanged from the EIA and ENTSO-E `writers.py`, which held equal copies. One row per HTTP
200 response, append-only and partitioned by `ingestion_date` (ADR-0005). Which table a source
appends to, and how it builds a row, stay with the source.
"""

from typing import Final

from deltalake import Field as DeltaField
from deltalake import Schema
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import string_field

HTTP_OK: Final = 200
BRONZE_PARTITION_BY: Final[tuple[str, ...]] = ("ingestion_date",)

BRONZE_SCHEMA: Final = Schema(
    [
        string_field("source"),
        string_field("run_id"),
        string_field("route"),
        string_field("params"),
        DeltaField("page_offset", PrimitiveType("long"), nullable=False),
        DeltaField("http_status", PrimitiveType("integer"), nullable=False),
        string_field("payload"),
        string_field("payload_hash"),
        DeltaField("requested_start", PrimitiveType("timestamp"), nullable=True),
        DeltaField("requested_end", PrimitiveType("timestamp"), nullable=True),
        DeltaField("effective_start", PrimitiveType("timestamp"), nullable=False),
        DeltaField("effective_end", PrimitiveType("timestamp"), nullable=False),
        DeltaField("ingested_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("ingestion_date", PrimitiveType("date"), nullable=False),
    ]
)
