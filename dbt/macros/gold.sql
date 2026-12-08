{# Spec 5a late horizon: Gold accepts a Silver row when its own ingestion - event time <= 48h. #}
{% macro within_horizon() -%}
    ingestion_timestamp <= event_timestamp + make_interval(0, 0, 0, 0, {{ var('late_horizon_hours') }})
{%- endmacro %}

{#
  event_date partitions holding Silver rows newer than this Gold model's watermark. Each Gold row
  carries _partition_watermark = the latest _bronze_ingested_at of ALL Silver rows of its
  event_date, so a rewritten partition's watermark covers rows the model filters out too.
#}
{% macro changed_partitions(silver) -%}
    select distinct event_date from {{ silver }}
    where _bronze_ingested_at > (
        select coalesce(max(_partition_watermark), timestamp '1970-01-01') from {{ this }}
    )
{%- endmacro %}

{# Silver rows of the partitions to (re)build, with their partition watermark. #}
{% macro gold_input(silver) -%}
    select *, max(_bronze_ingested_at) over (partition by event_date) as _partition_watermark
    from {{ silver }}
    {% if is_incremental() %}
    where event_date in ({{ changed_partitions(silver) }})
    {% endif %}
{%- endmacro %}
