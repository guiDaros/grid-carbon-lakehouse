-- Day-ahead price in EUR/MWh (FR-6, D-9): the sequence of the zone, '' where there is none.
with chosen as (
    select prices.*
    from {{ ref('stg_entsoe__day_ahead_price') }} as prices
    inner join {{ ref('zones') }} as zones
        on prices.zone = zones.zone and prices.sequence = coalesce(zones.price_sequence, '')
),

hourly as (
    {{ finest_full_hour_mean('chosen') }}
)

select zone, hour_utc, value as price_eur_per_mwh from hourly
