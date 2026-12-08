{#
  One row per (event_date, player_id) over Silver events within the 48h horizon (spec 5a).
  insert_overwrite rewrites only the event_date partitions with new Silver rows (plan Task 7).
#}
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by=['event_date'],
) }}

with silver as (
    {{ gold_input(ref('silver_player_events')) }}
)

select
    player_id,
    count(*) as events,
    sum(case when event_type = 'session_start' then 1 else 0 end) as sessions,
    count(distinct game_id) as games,
    min(event_timestamp) as first_event_at,
    max(event_timestamp) as last_event_at,
    max(_partition_watermark) as _partition_watermark,
    event_date
from silver
where {{ within_horizon() }}
group by event_date, player_id
