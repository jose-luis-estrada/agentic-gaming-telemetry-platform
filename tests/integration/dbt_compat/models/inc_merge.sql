{{ config(
    materialized='incremental',
    file_format='delta',
    incremental_strategy='merge',
    unique_key='id',
    location_root=var('root'),
) }}
select id, v, batch from delta.`{{ var('src') }}`
{% if is_incremental() %} where batch = {{ var('batch') }} {% endif %}
