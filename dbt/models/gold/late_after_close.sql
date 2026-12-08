{#
  Silver rows past the 48h horizon (spec 5a), one row per Silver grain (event_id, dedup_group).
  With player_daily's events they add up to Silver per event_date (assert_horizon_split).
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
    event_id,
    dedup_group,
    player_id,
    game_id,
    event_type,
    event_timestamp,
    ingestion_timestamp,
    (unix_micros(ingestion_timestamp) - unix_micros(event_timestamp)) / 1e6 as lateness_seconds,
    _source_file,
    _source_row,
    _partition_watermark,
    event_date
from silver
where not ({{ within_horizon() }})
