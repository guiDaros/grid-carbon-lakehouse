select
    zone,
    psr_type,
    direction,
    period_start_utc,
    resolution,
    value,
    units
from delta_scan('{{ var("silver_entsoe_generation_by_type") }}')
