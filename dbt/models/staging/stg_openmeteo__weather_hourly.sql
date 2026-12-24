select
    zone,
    period_start_utc as hour_utc,
    temperature_2m,
    wind_speed_10m,
    wind_speed_100m,
    shortwave_radiation,
    cloud_cover
from delta_scan('{{ var("silver_openmeteo_weather_hourly") }}')
