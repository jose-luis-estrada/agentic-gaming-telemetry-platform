{# Schemas are the layer names ("silver", "gold"), optionally prefixed for test isolation. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ var('db_prefix') }}{{ custom_schema_name or target.schema }}
{%- endmacro %}
