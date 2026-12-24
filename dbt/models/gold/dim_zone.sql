select
    cast(zone as varchar) as zone,
    cast(region as varchar) as region,
    cast(source_system as varchar) as source_system,
    -- '' for the EU zones whose prices carry no sequence; NULL for the US zones.
    cast(
        case when source_system = 'entsoe' then coalesce(price_sequence, '') end as varchar
    ) as price_sequence
from {{ ref('zones') }}
