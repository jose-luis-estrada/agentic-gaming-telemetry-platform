{#
  One row per (event_date, game_id) over Silver events within the 48h horizon (spec 5a, Lead
  checkpoint 2). insert_overwrite rewrites only the event_date partitions with new Silver rows
  (plan Task 7, ADR-0006).
#}
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by=['event_date'],
) }}

with silver as (
    {{ gold_input(ref('silver_player_events')) }}
),

game_metrics as (
    select
        game_id,
        count(*) as events,
        count(distinct player_id) as active_players,
        sum(case when event_type = 'session_start' then 1 else 0 end) as sessions_started,
        sum(case when event_type = 'session_end' then 1 else 0 end) as sessions_ended,
        sum(case when event_type = 'match_start' then 1 else 0 end) as matches_started,
        sum(case when event_type = 'match_end' then 1 else 0 end) as matches_completed,
        sum(case when event_type = 'level_up' then 1 else 0 end) as level_ups,
        max(_partition_watermark) as _partition_watermark,
        event_date
    from silver
    where {{ within_horizon() }}
    group by event_date, game_id
)

select
    game_id,
    events,
    active_players,
    sessions_started,
    sessions_ended,
    matches_started,
    matches_completed,
    level_ups,
    events / nullif(active_players, 0) as events_per_player,
    sessions_started / nullif(active_players, 0) as sessions_per_player,
    matches_started / nullif(active_players, 0) as matches_per_player,
    _partition_watermark,
    event_date
from game_metrics
