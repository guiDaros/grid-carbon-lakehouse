{# Intervals that make up one hour at an ENTSO-E resolution; NULL for an unknown one. #}
{% macro intervals_per_hour(column) -%}
    case {{ column }} when 'PT15M' then 4 when 'PT30M' then 2 when 'PT60M' then 1 end
{%- endmacro %}

{#
    Hourly mean of an ENTSO-E series (D-4): the finest resolution that fully covers the hour,
    NULL if none does. `relation` has zone, period_start_utc, resolution and value.
#}
{% macro finest_full_hour_mean(relation) -%}
    select
        zone,
        hour_utc,
        arg_max(mean_value, per_hour) filter (where intervals = per_hour) as value
    from (
        select
            zone,
            date_trunc('hour', period_start_utc) as hour_utc,
            {{ intervals_per_hour('resolution') }} as per_hour,
            count(distinct period_start_utc) as intervals,
            avg(value) as mean_value
        from {{ relation }}
        group by all
    ) as by_resolution
    group by zone, hour_utc
{%- endmacro %}
