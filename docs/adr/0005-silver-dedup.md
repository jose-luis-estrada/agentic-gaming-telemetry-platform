# 0005. Silver deduplication and incremental merge

- Status: Accepted (Lead, 2026-12-08; Delta-version watermark deferred until after M1)
- Date: 2026-12-08

## Context
Spec section 5a fixes the player_events semantics: identity `event_id`; winner = max
(`producer_id`, `source_sequence_number`) by `row_number` (not rank); a 72h window between copies
of one identity, anchored on the earliest ingestion; copies beyond the window survive (+5 on dev).
Silver is Bronze minus quarantine, matched per row (decision D3). Plan Task 6 sets the grain
(`event_id`, `dedup_group`) and an incremental `merge` that recomputes only identities present in
new Bronze rows. dbt owns Silver (spec section 5); Delta is single-writer (spec section 6).

## Decision
- **Input:** `clean_rows(source)` = `bronze.<source>` LEFT ANTI JOIN `quarantine.<source>` on
  (`_source_file`, `_source_row`). A valid copy whose sibling copy was quarantined reaches Silver.
- **Window:** a copy is in the window when `ingestion_timestamp <= min(ingestion_timestamp) +
  72h` over the identity's clean copies; the boundary is inclusive. The 72h comes from the dbt var
  `dedup_window_hours`, unit-tested equal to the contract's value.
- **Groups:** in-window copies form group 0 and keep one winner: `row_number()` ordered by
  `producer_id desc, source_sequence_number desc, _source_file, _source_row`. The lineage columns
  are the deterministic tie-break for byte-identical copies (same producer and sequence): the
  lowest `_source_file`, then the lowest `_source_row`, wins (lexical path order, not landing
  time). A NULL `producer_id` or `source_sequence_number` ranks below any value (DESC sorts
  NULLs last); a NULL `producer_id` is tested, a NULL `source_sequence_number` is argued. Each copy beyond the window is its own group 1, 2, ... in order of
  (`ingestion_timestamp`, `_source_file`, `_source_row`).
- **silver_purchases:** one row per `purchase_id`; if copies ever arrive, the latest
  `purchase_timestamp` wins, tie-broken by lineage (purchases seed no copies, spec 5a).
- **Incremental:** Delta `merge` on the grain. Each row carries `_bronze_ingested_at`, the latest
  Bronze `_ingested_at` of its identity; a run recomputes every identity (all of its clean copies)
  that has a Bronze row newer than `max(_bronze_ingested_at)` in Silver. Recomputing a whole
  identity yields the same rows as a full build, so a rerun is a no-op.
- Tables are partitioned by `event_date` and live in `<db_prefix>silver` (prefix empty outside
  tests).

## Alternatives
- Anchor the window on the first landed copy, or chain windows copy to copy: contradicts spec 5a.
- `rank()` or no lineage tie-break: identical copies would tie and both survive, or the winner
  would depend on Spark's scan order.
- `insert_overwrite` by `event_date`: a late copy can belong to another partition's identity;
  merge on the grain is the plan's choice.
- A watermark table or Delta change data feed: more moving parts; the per-row watermark column
  is enough at M1 scale.

## Consequences
- An identity's group count never shrinks: a new copy can only lower the anchor, which moves
  copies out of the window, never in. Groups are renumbered by ingestion order, and the merge
  updates them in place, so no stale group row is left behind. Tested for one case (an earlier
  copy that moves the former winner out of the window); the general claim is argued.
- Every run, incremental included, scans Bronze and quarantine for the anti-join and the
  watermark filter (dev rerun ~97 s). Accepted for M1; revisit in the post-M1 scalability
  evaluation alongside ADR-0004's full-scan gate.
- **Ordering assumption (Task 8 orchestration):** dbt runs after the gate. If dbt ran between an
  ingest and its gate, an invalid row could reach Silver, and a later quarantine would not
  remove it. Stage ordering and single-writer enforcement belong to Task 8.
- **Watermark clock:** Ingest `_ingested_at` values must increase across runs, or rows at or
  below the Silver watermark would be skipped. Ingest enforces this before writing (Bronze clock
  guard, Task 7 PR, [ADR-0007](0007-bronze-clock-guard.md)). A Delta-version watermark is the
  deferred alternative (after M1).
- Recovery from a `dbt build` interrupted mid-run is argued (one Delta commit per model) and is
  checked in Lead checkpoint 3.
- The Lead's Gold model (`game_health_daily`) and the late horizon belong to Task 7.

## Verification
In the pipeline container, branch `feat/silver-dbt`.
- `tests/integration/test_dbt_silver.py`, handcrafted landing:
  - two in-window copies: max (`producer_id`, `source_sequence_number`) wins;
  - byte-identical copies: the lowest lineage (`a.parquet` row 2) wins;
  - a NULL `producer_id` copy loses to a non-NULL one;
  - window: a copy at exactly +72h is in group 0; +72h+1µs and +80h are groups 1 and 2;
  - Review Focus 3: the anchor is the earliest ingestion (landed second), not the first landed
    copy, so a copy 100h after it is group 1;
  - D3: a quarantined copy that would have won is excluded and its valid sibling wins;
    an identity whose only copy is quarantined is absent;
  - incremental: a later file changes one identity's winner, adds one identity, and gives a
    third an earlier copy that lowers its anchor, so the former winner (70h after the old
    anchor, 80h after the new) becomes group 1 and the group-0 row is updated, not duplicated;
    all other rows are unchanged; a further `dbt build` changes nothing.
  - Mutation checks (each made the test fail, then was reverted): strict `<` at the boundary
    (`assert_dedup_winner`), reversed lineage tie-break (lineage assertion), anti-join removed
    (`not_null` on `event_timestamp`), incremental scope emptied (`assert_dedup_winner`),
    NULL producers sorted first (`assert_dedup_winner`, after making it NULL-aware: the
    first version missed this case).
- tiny: Silver player_events 49,992 = 50,000 distinct + 2 out-of-window − 10 quarantined;
  purchases 3,500; a second `dbt build` leaves every row (checksum) unchanged.
- dev (canonical tables, `dbt build` twice): 13/13 dbt tests pass both times;
  `silver.silver_player_events` 5,000,005 rows = 5,000,005 unique grain keys (group 0:
  5,000,000; group 1: 5); `silver.silver_purchases` 350,000; the second build wrote no Delta
  commit. 218 s then 97 s; peak pipeline container memory 5,149 MiB.
