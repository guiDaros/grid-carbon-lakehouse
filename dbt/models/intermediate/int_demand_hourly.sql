-- Realised demand in MWh (FR-5): EU hourly mean of the load power, US type `D` rows.
with entsoe as (
    {{ finest_full_hour_mean(ref('stg_entsoe__actual_load')) }}
)

select zone, hour_utc, value as demand_mwh from entsoe
union all
select zone, hour_utc, value as demand_mwh
from {{ ref('stg_eia__region_hourly') }}
where series_type = 'D' and not is_forecast
