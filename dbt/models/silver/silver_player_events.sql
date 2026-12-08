{#
  One row per (event_id, dedup_group), spec 5a and ADR-0005.
  - Copies whose ingestion is within dedup_window_hours of the identity's EARLIEST ingestion
    form group 0; the winner is max (producer_id, source_sequence_number) by row_number, with
    (_source_file, _source_row) as the deterministic tie-break for identical copies.
  - Each copy beyond the window survives as its own group 1, 2, ... in ingestion order.
  Incremental runs recompute whole identities that have Bronze rows newer than the last run.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['event_id', 'dedup_group'],
    partition_by=['event_date'],
) }}

with clean as (
    {{ clean_rows('player_events') }}
),

scoped as (
    select * from clean
    {% if is_incremental() %}
    where event_id in (
        select event_id from clean
        where _ingested_at > (
            select coalesce(max(_bronze_ingested_at), timestamp '1970-01-01') from {{ this }}
        )
    )
    {% endif %}
),

windowed as (
    select
        *,
        ingestion_timestamp <= min(ingestion_timestamp) over (partition by event_id)
            + make_interval(0, 0, 0, 0, {{ var('dedup_window_hours') }}) as _in_window,
        max(_ingested_at) over (partition by event_id) as _bronze_ingested_at
    from scoped
),

ranked as (
    select
        *,
        row_number() over (
            partition by event_id, _in_window
            order by producer_id desc, source_sequence_number desc, _source_file, _source_row
        ) as _winner_rank,
        row_number() over (
            partition by event_id, _in_window
            order by ingestion_timestamp, _source_file, _source_row
        ) as _late_rank
    from windowed
)

select
    event_id,
    case when _in_window then 0 else _late_rank end as dedup_group,
    player_id,
    game_id,
    event_type,
    event_timestamp,
    ingestion_timestamp,
    producer_id,
    source_sequence_number,
    metadata,
    stack_trace,
    event_date,
    _source_file,
    _source_row,
    _ingested_at,
    _bronze_ingested_at
from ranked
where not _in_window or _winner_rank = 1
