-- One row per series (zone, source code) and hour that has any silver row (D-18).
with entsoe_resolutions as (
    -- Both directions together: a code can switch direction within an hour.
    select
        zone,
        psr_type as code,
        date_trunc('hour', period_start_utc) as hour_utc,
        {{ intervals_per_hour('resolution') }} as per_hour,
        count(distinct period_start_utc) as intervals,
        coalesce(sum(value) filter (where direction = 'generation'), 0) as generation_sum
    from {{ ref('stg_entsoe__generation_by_type') }}
    group by all
),

series as (
    -- The finest full resolution wins (D-4); consumption counts as 0 generation (D-3).
    select
        'entsoe' as source_system,
        zone,
        code,
        hour_utc,
        coalesce(bool_or(intervals = per_hour), false) as is_covered,
        arg_max(generation_sum / per_hour, per_hour)
            filter (where intervals = per_hour) as generation_mwh
    from entsoe_resolutions
    group by zone, code, hour_utc

    union all

    -- A NULL value is not covered; a negative one is 0 (D-15). `greatest` ignores NULLs.
    select
        'eia' as source_system,
        zone,
        fueltype as code,
        hour_utc,
        value is not null as is_covered,
        case when value is not null then greatest(value, 0) end as generation_mwh
    from {{ ref('stg_eia__fuel_type_hourly') }}
)

select
    series.zone,
    series.code,
    series.hour_utc,
    series.is_covered,
    series.generation_mwh,
    energy.energy_source,
    energy.factor_g_per_kwh,
    energy.is_renewable,
    energy.is_storage
from series
left join {{ ref('source_codes') }} as codes
    on series.source_system = codes.source_system and series.code = codes.code
left join {{ ref('energy_sources') }} as energy
    on codes.energy_source = energy.energy_source
