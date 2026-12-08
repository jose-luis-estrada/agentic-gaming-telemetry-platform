-- Fails for every group-0 winner that a clean in-window copy of the same identity beats on
-- (producer_id, source_sequence_number), i.e. a non-max winner (spec 5a). NULL ranks below any
-- value, as in the model's DESC (nulls last) order; -1 stands for NULL (ids are >= 0).
with clean as (
    {{ clean_rows('player_events') }}
),

in_window as (
    select c.*
    from clean as c
    inner join (
        select event_id, min(ingestion_timestamp) as anchor from clean group by event_id
    ) as a on c.event_id = a.event_id
    where c.ingestion_timestamp
        <= a.anchor + make_interval(0, 0, 0, 0, {{ var('dedup_window_hours') }})
)

select s.event_id
from {{ ref('silver_player_events') }} as s
inner join in_window as w on s.event_id = w.event_id
where s.dedup_group = 0
    and (
        coalesce(w.producer_id, -1) > coalesce(s.producer_id, -1)
        or (coalesce(w.producer_id, -1) = coalesce(s.producer_id, -1)
            and coalesce(w.source_sequence_number, -1) > coalesce(s.source_sequence_number, -1))
    )
