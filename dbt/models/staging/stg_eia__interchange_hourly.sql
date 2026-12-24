-- Not used by gold (no cross-border flows, D-3) and not a required table (FR-15).
{{ config(enabled=var('silver_eia_interchange_hourly', none) is not none) }}

select
    fromba as from_zone,
    toba as to_zone,
    period_start_utc as hour_utc,
    value,
    units
from delta_scan('{{ var("silver_eia_interchange_hourly", "") }}')
