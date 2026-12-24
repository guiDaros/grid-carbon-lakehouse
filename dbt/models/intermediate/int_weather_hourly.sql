-- Weather of the hours that had ended when the build started (FR-7, D-23).
select *
from {{ ref('stg_openmeteo__weather_hourly') }}
where hour_utc + interval 1 hour <= cast('{{ var("built_at") }}' as timestamptz)
