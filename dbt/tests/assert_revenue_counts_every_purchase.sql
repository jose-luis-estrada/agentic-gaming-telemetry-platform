-- Every Silver purchase is counted once in revenue_daily, per event_date.
with silver as (
    select event_date, count(*) as n from {{ ref('silver_purchases') }} group by event_date
),

gold as (
    select event_date, sum(purchases) as n from {{ ref('revenue_daily') }} group by event_date
)

select coalesce(s.event_date, g.event_date) as event_date, s.n as silver, g.n as gold
from silver as s
full outer join gold as g on s.event_date = g.event_date
where coalesce(s.n, 0) <> coalesce(g.n, 0)
