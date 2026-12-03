{{ config(
    materialized='incremental',
    file_format='delta',
    incremental_strategy='insert_overwrite',
    partition_by=['p'],
    location_root=var('root'),
) }}
select id, v, p from delta.`{{ var('src_parts') }}`
{% if is_incremental() %} where p = 2 {% endif %}
