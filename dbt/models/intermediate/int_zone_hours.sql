-- Every zone-hour with a generation, demand or price row, and its completeness (D-18).
-- Storage series are never expected: they do not feed the intensity.
with zone_hours as (
    select zone, hour_utc from {{ ref('int_generation_series_hours') }}
    union
    select zone, hour_utc from {{ ref('int_demand_hourly') }}
    union
    select zone, hour_utc from {{ ref('int_price_hourly') }}
),

expected as (
    select distinct zone, date_trunc('day', hour_utc) as day_utc, code
    from {{ ref('int_generation_series_hours') }}
    where not is_storage
),

counted as (
    select
        zone_hours.zone,
        zone_hours.hour_utc,
        count(expected.code) as expected_series,
        count(*) filter (where series.is_covered) as covered_series
    from zone_hours
    left join expected
        on zone_hours.zone = expected.zone
        and date_trunc('day', zone_hours.hour_utc) = expected.day_utc
    left join {{ ref('int_generation_series_hours') }} as series
        on expected.zone = series.zone
        and expected.code = series.code
        and zone_hours.hour_utc = series.hour_utc
    group by zone_hours.zone, zone_hours.hour_utc
)

select
    *,
    covered_series < expected_series as is_incomplete
from counted
