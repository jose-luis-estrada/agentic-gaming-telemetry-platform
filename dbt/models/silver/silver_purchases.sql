{#
  One row per purchase_id (spec 5a: single producer, ordering on purchase_timestamp, no seeded
  defects). Should copies ever arrive, the latest purchase_timestamp wins, tie-broken by
  (_source_file, _source_row). Incremental runs recompute purchases with newer Bronze rows.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='purchase_id',
    partition_by=['event_date'],
) }}

with clean as (
    {{ clean_rows('purchases') }}
),

scoped as (
    select * from clean
    {% if is_incremental() %}
    where purchase_id in (
        select purchase_id from clean
        where _ingested_at > (
            select coalesce(max(_bronze_ingested_at), timestamp '1970-01-01') from {{ this }}
        )
    )
    {% endif %}
),

ranked as (
    select
        *,
        max(_ingested_at) over (partition by purchase_id) as _bronze_ingested_at,
        row_number() over (
            partition by purchase_id
            order by purchase_timestamp desc, _source_file, _source_row
        ) as _rank
    from scoped
)

select
    purchase_id,
    player_id,
    item_id,
    item_category,
    currency,
    price_usd,
    purchase_timestamp,
    event_date,
    _source_file,
    _source_row,
    _ingested_at,
    _bronze_ingested_at
from ranked
where _rank = 1
