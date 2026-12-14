with player_totals as (
    select
        event_date,
        sum(events) as total_events
    from {{ ref('player_daily') }}
    group by event_date
),

game_totals as (
    select
        event_date,
        sum(events) as total_events
    from {{ ref('game_health_daily') }}
    group by event_date
)

select
    pt.event_date as player_date,
    gt.event_date as game_date,
    pt.total_events as player_events,
    gt.total_events as game_events
from player_totals pt
full outer join game_totals gt
    on pt.event_date = gt.event_date
where pt.total_events <> gt.total_events
    or pt.event_date is null
    or gt.event_date is null
