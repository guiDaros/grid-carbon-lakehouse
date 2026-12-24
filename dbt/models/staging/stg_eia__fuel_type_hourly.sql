select
    respondent as zone,
    fueltype,
    period_start_utc as hour_utc,
    value,
    units
from delta_scan('{{ var("silver_eia_fuel_type_hourly") }}')
