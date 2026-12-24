select
    cast(energy_source as varchar) as energy_source,
    cast(factor_g_per_kwh as double) as factor_g_per_kwh,
    cast(factor_source as varchar) as factor_source,
    cast(factor_table as varchar) as factor_table,
    cast(factor_row as varchar) as factor_row,
    cast(factor_statistic as varchar) as factor_statistic,
    cast(factor_page as bigint) as factor_page,
    cast(is_renewable as boolean) as is_renewable,
    cast(is_storage as boolean) as is_storage
from {{ ref('energy_sources') }}
