select
    zone,
    period_start_utc,
    resolution,
    value,
    units
from delta_scan('{{ var("silver_entsoe_actual_load") }}')
