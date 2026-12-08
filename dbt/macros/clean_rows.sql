{# Bronze rows of a source that are not quarantined, matched per row (decision D3). #}
{% macro clean_rows(source_name) -%}
    select b.*
    from {{ source('bronze', source_name) }} as b
    left anti join {{ source('quarantine', source_name) }} as q
        on b._source_file = q._source_file and b._source_row = q._source_row
{%- endmacro %}
