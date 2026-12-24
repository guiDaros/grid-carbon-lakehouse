{#
    The relationship from a staging code to the `source_codes` seed (D-2). It raises instead of
    returning rows, so that the build result names the unmapped codes (AC-2). The `error` call
    sits in the `where` clause: DuckDB would prune it from an unused select list.
#}
{% test known_code(model, column_name, source_system) %}
select codes
from (
    select string_agg(distinct {{ column_name }}, ', ' order by {{ column_name }}) as codes
    from {{ model }}
    where {{ column_name }} not in (
        select code from {{ ref('source_codes') }} where source_system = '{{ source_system }}'
    )
    having count(*) > 0
) as unmapped
where error('unmapped {{ source_system }} code: ' || codes) is null
{% endtest %}
