-- Spec 9: Gold within-horizon + late_after_close = Silver, checked per event_date. Fails for
-- every partition where the two Gold models do not add up to Silver (e.g. a stale partition).
with silver as (
    select event_date, count(*) as n from {{ ref('silver_player_events') }} group by event_date
),

within as (
    select event_date, sum(events) as n from {{ ref('player_daily') }} group by event_date
),

late as (
    select event_date, count(*) as n from {{ ref('late_after_close') }} group by event_date
),

dates as (
    select event_date from silver
    union
    select event_date from within
    union
    select event_date from late
)

select d.event_date, s.n as silver, w.n as within_horizon, l.n as late_after_close
from dates as d
left join silver as s on d.event_date = s.event_date
left join within as w on d.event_date = w.event_date
left join late as l on d.event_date = l.event_date
where coalesce(s.n, 0) <> coalesce(w.n, 0) + coalesce(l.n, 0)
