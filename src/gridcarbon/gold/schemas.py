"""Delta schema and key of each gold table (specs/005 design.md, "Data contracts").

The columns of a model must be the columns here, in this order, except `PUBLISH_COLUMNS`, which
`publish` adds to the facts.
"""

from dataclasses import dataclass
from typing import Final

from deltalake import Field, Schema
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import string_field

# Run metadata of the facts: added at publish, not compared with the model.
PUBLISH_COLUMNS: Final = ("last_updated_at", "last_run_id")
# The time column of every fact: what `--start` / `--end` select.
HOUR_COLUMN: Final = "hour_utc"


@dataclass(frozen=True)
class GoldTable:
    """One gold table. `name` is the dbt model and the table directory."""

    name: str
    schema: Schema
    keys: tuple[str, ...]

    @property
    def is_fact(self) -> bool:
        return HOUR_COLUMN in self.keys


def _double(name: str) -> Field:
    return Field(name, PrimitiveType("double"), nullable=True)


def _publish_fields() -> list[Field]:
    return [
        Field("last_updated_at", PrimitiveType("timestamp"), nullable=False),
        string_field("last_run_id"),
    ]


def _hour() -> Field:
    return Field(HOUR_COLUMN, PrimitiveType("timestamp"), nullable=False)


DIM_ZONE: Final = GoldTable(
    "dim_zone",
    Schema(
        [
            string_field("zone"),
            string_field("region"),
            string_field("source_system"),
            string_field("price_sequence", nullable=True),
        ]
    ),
    ("zone",),
)

DIM_ENERGY_SOURCE: Final = GoldTable(
    "dim_energy_source",
    Schema(
        [
            string_field("energy_source"),
            _double("factor_g_per_kwh"),
            string_field("factor_source", nullable=True),
            string_field("factor_table", nullable=True),
            string_field("factor_row", nullable=True),
            string_field("factor_statistic", nullable=True),
            Field("factor_page", PrimitiveType("long"), nullable=True),
            Field("is_renewable", PrimitiveType("boolean"), nullable=False),
            Field("is_storage", PrimitiveType("boolean"), nullable=False),
        ]
    ),
    ("energy_source",),
)

FCT_GENERATION_HOURLY: Final = GoldTable(
    "fct_generation_hourly",
    Schema(
        [
            string_field("zone"),
            _hour(),
            string_field("energy_source"),
            _double("generation_mwh"),
            *_publish_fields(),
        ]
    ),
    ("zone", HOUR_COLUMN, "energy_source"),
)

FCT_ZONE_HOURLY: Final = GoldTable(
    "fct_zone_hourly",
    Schema(
        [
            string_field("zone"),
            _hour(),
            _double("generation_mwh"),
            _double("factor_coverage_pct"),
            _double("carbon_intensity_g_per_kwh"),
            _double("renewable_share_pct"),
            _double("demand_mwh"),
            _double("price_eur_per_mwh"),
            _double("temperature_2m"),
            _double("wind_speed_10m"),
            _double("wind_speed_100m"),
            _double("shortwave_radiation"),
            _double("cloud_cover"),
            _double("clean_cheap_window_score"),
            string_field("score_basis"),
            *_publish_fields(),
        ]
    ),
    ("zone", HOUR_COLUMN),
)

# In write order: dimensions first.
GOLD_TABLES: Final = (DIM_ZONE, DIM_ENERGY_SOURCE, FCT_GENERATION_HOURLY, FCT_ZONE_HOURLY)
