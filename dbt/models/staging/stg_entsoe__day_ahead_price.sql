select
    zone,
    sequence,
    period_start_utc,
    resolution,
    value,
    units
from delta_scan('{{ var("silver_entsoe_day_ahead_price") }}')
