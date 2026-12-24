-- Generation per energy source. A source's series of a day are expected in every hour of it;
-- storage rows are here for explanation and are part of no total.
with expected as (
    select distinct zone, date_trunc('day', hour_utc) as day_utc, code, energy_source
    from {{ ref('int_generation_series_hours') }}
)

select
    cast(zone_hours.zone as varchar) as zone,
    cast(zone_hours.hour_utc as timestamptz) as hour_utc,
    cast(expected.energy_source as varchar) as energy_source,
    cast(
        case
            when bool_and(coalesce(series.is_covered, false))
                then round(sum(series.generation_mwh), 6)
        end as double
    ) as generation_mwh
from {{ ref('int_zone_hours') }} as zone_hours
inner join expected
    on zone_hours.zone = expected.zone
    and date_trunc('day', zone_hours.hour_utc) = expected.day_utc
left join {{ ref('int_generation_series_hours') }} as series
    on expected.zone = series.zone
    and expected.code = series.code
    and zone_hours.hour_utc = series.hour_utc
group by all
