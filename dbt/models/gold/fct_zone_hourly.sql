with generation as (
    -- Complete hours only, storage left out (D-14, D-18).
    select
        series.zone,
        series.hour_utc,
        sum(series.generation_mwh) as total_mwh,
        coalesce(
            sum(series.generation_mwh) filter (where series.factor_g_per_kwh is not null), 0
        ) as with_factor_mwh,
        sum(series.generation_mwh * series.factor_g_per_kwh) as emissions_kg,
        coalesce(
            sum(series.generation_mwh) filter (where series.is_renewable), 0
        ) as renewable_mwh
    from {{ ref('int_generation_series_hours') }} as series
    inner join {{ ref('int_zone_hours') }} as zone_hours
        on series.zone = zone_hours.zone and series.hour_utc = zone_hours.hour_utc
    where not series.is_storage and not zone_hours.is_incomplete and series.is_covered
    group by series.zone, series.hour_utc
),

hourly as (
    -- Rounded so that a rebuild gives the same bits (D-19); the score uses these values.
    select
        zone_hours.zone,
        zone_hours.hour_utc,
        case when zones.region = 'US' then 'carbon' else 'carbon_price' end as score_basis,
        round(generation.total_mwh, 6) as generation_mwh,
        round(
            100 * generation.with_factor_mwh / nullif(generation.total_mwh, 0), 6
        ) as factor_coverage_pct,
        round(
            generation.emissions_kg / nullif(generation.with_factor_mwh, 0), 6
        ) as carbon_intensity_g_per_kwh,
        round(
            100 * generation.renewable_mwh / nullif(generation.total_mwh, 0), 6
        ) as renewable_share_pct,
        round(demand.demand_mwh, 6) as demand_mwh,
        round(price.price_eur_per_mwh, 6) as price_eur_per_mwh,
        round(weather.temperature_2m, 6) as temperature_2m,
        round(weather.wind_speed_10m, 6) as wind_speed_10m,
        round(weather.wind_speed_100m, 6) as wind_speed_100m,
        round(weather.shortwave_radiation, 6) as shortwave_radiation,
        round(weather.cloud_cover, 6) as cloud_cover
    from {{ ref('int_zone_hours') }} as zone_hours
    left join {{ ref('zones') }} as zones on zone_hours.zone = zones.zone
    left join generation
        on zone_hours.zone = generation.zone and zone_hours.hour_utc = generation.hour_utc
    left join {{ ref('int_demand_hourly') }} as demand
        on zone_hours.zone = demand.zone and zone_hours.hour_utc = demand.hour_utc
    left join {{ ref('int_price_hourly') }} as price
        on zone_hours.zone = price.zone and zone_hours.hour_utc = price.hour_utc
    left join {{ ref('int_weather_hourly') }} as weather
        on zone_hours.zone = weather.zone and zone_hours.hour_utc = weather.hour_utc
),

ranked as (
    -- Trailing 720 hours of the zone, the hour included (D-21). NULLs rank last and are not
    -- counted, so for a value the rank is 1 + the number of smaller values in the window.
    select
        *,
        rank(order by carbon_intensity_g_per_kwh nulls last) over last_720h as carbon_rank,
        count(carbon_intensity_g_per_kwh) over last_720h as carbon_values,
        rank(order by price_eur_per_mwh nulls last) over last_720h as price_rank,
        count(price_eur_per_mwh) over last_720h as price_values
    from hourly
    window last_720h as (
        partition by zone
        order by hour_utc
        range between interval 719 hours preceding and current row
    )
),

scored as (
    select
        *,
        case
            when carbon_intensity_g_per_kwh is not null and carbon_values >= 24
                then (carbon_rank - 1) / (carbon_values - 1)
        end as carbon_percentile,
        case
            when price_eur_per_mwh is not null and price_values >= 24
                then (price_rank - 1) / (price_values - 1)
        end as price_percentile
    from ranked
)

select
    cast(zone as varchar) as zone,
    cast(hour_utc as timestamptz) as hour_utc,
    cast(generation_mwh as double) as generation_mwh,
    cast(factor_coverage_pct as double) as factor_coverage_pct,
    cast(carbon_intensity_g_per_kwh as double) as carbon_intensity_g_per_kwh,
    cast(renewable_share_pct as double) as renewable_share_pct,
    cast(demand_mwh as double) as demand_mwh,
    cast(price_eur_per_mwh as double) as price_eur_per_mwh,
    cast(temperature_2m as double) as temperature_2m,
    cast(wind_speed_10m as double) as wind_speed_10m,
    cast(wind_speed_100m as double) as wind_speed_100m,
    cast(shortwave_radiation as double) as shortwave_radiation,
    cast(cloud_cover as double) as cloud_cover,
    cast(
        round(
            case
                when score_basis = 'carbon' then 1 - carbon_percentile
                else 1 - (carbon_percentile + price_percentile) / 2
            end, 6
        ) as double
    ) as clean_cheap_window_score,
    cast(score_basis as varchar) as score_basis
from scored
