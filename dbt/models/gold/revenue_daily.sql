{#
  One row per (event_date, item_category) over Silver purchases (no horizon: purchases carry no
  ingestion time, spec 5a). Revenue is summed as decimal so reruns are exact.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by=['event_date'],
) }}

with silver as (
    {{ gold_input(ref('silver_purchases')) }}
)

select
    item_category,
    count(*) as purchases,
    count(distinct player_id) as buyers,
    sum(cast(price_usd as decimal(12, 2))) as revenue_usd,
    max(_partition_watermark) as _partition_watermark,
    event_date
from silver
group by event_date, item_category
