select
    respondent as zone,
    type as series_type,
    period_start_utc as hour_utc,
    value,
    units,
    is_forecast
from delta_scan('{{ var("silver_eia_region_hourly") }}')
