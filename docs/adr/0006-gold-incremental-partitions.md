# 0006. Gold horizon and incremental partitions

- Status: Accepted (Lead, 2026-12-08, with the documented `insert_overwrite` limitations). Both
  limitations and the recovery were reproduced in Lead checkpoint 3 (Claude-executed, Lead-reviewed;
  Lead-directed update, 2026-12-14).
- Date: 2026-12-08

## Context
Spec 5a: Gold accepts a Silver row when `ingestion_timestamp − event_timestamp ≤ 48h`, otherwise
it goes to `late_after_close`; rewrites only affect `event_date` partitions; within + past horizon
= Silver. Plan Task 7: `insert_overwrite` on `event_date`, rewriting only partitions present in new
Silver rows. Review Focus 3: the horizon uses each surviving row's own timestamps. The Lead
writes `game_health_daily` (checkpoint 2); the agent writes the other three Gold models.

## Decision
- **Horizon:** macro `within_horizon()` = `ingestion_timestamp <= event_timestamp + 48h`
  (inclusive), on each Silver row's own timestamps. `late_horizon_hours` is a dbt var,
  unit-tested equal to the generator's `LATE_HORIZON_HOURS`.
- **Incremental scope:** every Gold row carries `_partition_watermark`, the latest
  `_bronze_ingested_at` over ALL Silver rows of its `event_date` (before any filter). Macro
  `gold_input(silver)` returns the Silver rows of the partitions holding a Silver row newer than
  `max(_partition_watermark)` of the model (all partitions on the first build), and the model
  rebuilds those partitions whole. `insert_overwrite` (dynamic partition overwrite) replaces
  only the partitions it outputs.
- **Models** (the partition column is last, as `insert_overwrite` expects):
  - `player_daily` (`event_date`, `player_id`): `events`, `sessions`, `games`,
    `first_event_at`, `last_event_at`, within the horizon;
  - `late_after_close` (`event_id`, `dedup_group`): the Silver rows past the horizon, with
    `lateness_seconds` and lineage;
  - `revenue_daily` (`event_date`, `item_category`): `purchases`, `buyers`, `revenue_usd`
    (decimal sum, exact across reruns); no horizon, since purchases carry no ingestion time.
- **Invariants as dbt tests:** `assert_horizon_split` (per `event_date`: Silver =
  `sum(player_daily.events)` + `count(late_after_close)`), `assert_revenue_counts_every_purchase`.
- **Ground truth:** the generator manifest gains `late_after_close`: Silver survivors whose own
  lateness exceeds 48h (an in-window copy wins and carries its later ingestion).

## Alternatives
- Per-model watermark from the model's own rows: a model that outputs nothing for a partition
  would rescan it on every run. The partition-level watermark is shared by all Gold models.
- `merge` on each Gold grain: cannot remove a row that no longer belongs (no deletes), and the
  plan specifies `insert_overwrite`.
- Full rebuild of Gold each run: simple but rewrites every partition, against spec 5a.

## Consequences
- A partition whose output for one model becomes empty is not overwritten (dynamic overwrite
  only replaces partitions it writes), so that model's old rows there would stay. This needs a
  Silver change that removes every row of a date from one model, e.g. every within-horizon row
  of a date becoming late after winner changes (a winning in-window copy is ingested later, so
  a late row never becomes on time). Not prevented. `assert_horizon_split` is expected to fail
  the build, because that date's counts would no longer add up, but this is untested; it runs
  after the models are written, so the stale rows would be in the table until a fix. Not seen
  on tiny or dev.
  *Update 2026-12-14 (Lead-directed), tested on a handcrafted 5-event set, not at dev scale:*
  a winning copy past the horizon emptied one date in `player_daily`; the stale row stayed and
  `assert_horizon_split` failed the build on that date.
- A Silver merge that moves an identity to another `event_date` (a new winner with a different
  `event_timestamp`) refreshes only the new date's watermark; the old date is not rebuilt and
  keeps a stale Gold row. `assert_horizon_split` is expected to fail on that date (untested).
  The generator is not expected to produce it: copies keep their original's `event_timestamp`.
  *Update 2026-12-14 (Lead-directed), tested on the same handcrafted set:* the old date kept a
  stale row and `assert_horizon_split` failed on it. `assert_game_health_event_totals` passed in
  both cases: `game_health_daily` and `player_daily` were stale in the same way, so it cannot
  detect them on its own.
- **Recovery (unverified):** after `assert_horizon_split` or `assert_game_health_event_totals`
  fails, rebuild all four Gold models whole, in the pipeline container, selected together so
  every Gold singular test reruns (a test whose parents are not all selected may be skipped):
  `dbt build --project-dir dbt --profiles-dir dbt/profiles --full-refresh --select player_daily
  late_after_close revenue_daily game_health_daily`. `game_health_daily` reads the same Silver
  rows as `player_daily`, so a stale `player_daily` date is assumed stale there too.
  Expected to restore correctness because a full refresh does the same work as the first build,
  which gave correct counts on tiny and dev. Not run.
  *Update 2026-12-14 (Lead-directed), tested on the handcrafted set (dev scale not run):* the
  full refresh of the four models passed every Gold test (30/30) and removed the stale rows; a
  following normal build passed 43/43. **Prefix handling:** the command above rebuilds the
  canonical Gold tables, because `db_prefix` defaults to `""`. For a prefixed run (`make
  pipeline PREFIX=name`), add the prefix, or the canonical tables are rebuilt instead:
  `dbt build --project-dir dbt --profiles-dir dbt/profiles --full-refresh --select player_daily
  late_after_close revenue_daily game_health_daily --vars '{"db_prefix": "name_"}'`.
  Hand-run dbt does not take the single-writer lock ([ADR-0008](0008-single-writer.md)): run it
  only when no pipeline run is active.
- **Open, Lead checkpoint 3:** reproduce both scenarios above (a date whose within-horizon rows
  all become late, and an identity moving to another `event_date`), check whether
  `assert_horizon_split` fails for each, and whether the full-refresh recovery restores
  correctness. Until then, detection is not claimed as guaranteed.
  *Update 2026-12-14:* done ([M1 checkpoints evidence](../agentic-log/m1-checkpoints.md)):
  `assert_horizon_split` detected both scenarios on the handcrafted set and the recovery restored
  correctness. Detection is still not claimed as
  guaranteed for every input or at dev scale.
- If the newest Silver rows fall only in partitions where a model writes nothing, that model's
  watermark does not advance and it re-scans those partitions next run (no rows change).
- Every incremental run scans Silver for the changed partitions (dev rerun of Silver + Gold with
  tests: 108 s). Revisit with the post-M1 scalability evaluation.
- `game_health_daily` (Lead, checkpoint 2; grain `event_date`, `game_id`) reuses `gold_input`
  and `within_horizon`, so it follows the same partition contract. `assert_game_health_event_totals`
  checks that its daily `events` equal `player_daily`'s.
- **Deferred data quality concern:** `player_id` and `game_id` are nullable in the
  `player_events` contract and no row rule quarantines a NULL. A NULL `player_id` forms a NULL
  group only in `player_daily` and fails its `not_null` test; `game_health_daily` would not fail
  but would undercount `active_players`, because `count(distinct player_id)` skips NULL. A NULL
  `game_id` forms a NULL group in `game_health_daily` and fails its `not_null` test. Either way the
  build fails loudly instead of being silently wrong. The generator produces no NULLs. Contracts
  and ingestion are unchanged in M1; a quarantine rule or a decision on NULL keys is deferred.

## Verification
In the pipeline container, branch `feat/gold`.
- `tests/integration/test_dbt_gold.py`:
  - handcrafted, three dates: rows at +1h and exactly +48h are within the horizon, +48h+1µs is
    late; a later file adds a 60h-late event and an on-time event of another player for
    2026-01-02: that partition is rewritten in `player_daily` and `late_after_close`, and a new
    purchase for 2026-01-01 rewrites only that partition of `revenue_daily`; the other partitions
    keep their data files;
  - tiny: `late_after_close` = ground truth 496; `sum(player_daily.events)` + 496 = Silver
    49,992; `revenue_daily` purchases = 3,500; a second build leaves every model's checksum and
    data files unchanged.
  - Mutation checks (each failed the test, then was reverted): strict `<` at the horizon
    (sample assertion), every partition rewritten each run (file assertion), no partition
    rewritten (`assert_horizon_split`), `revenue_daily` alone rewriting every partition (file
    assertion on 2026-01-03).
- Generator unit test (small and tiny) recomputes Silver survivors and their lateness from the
  files and matches `late_after_close`.
- dev (canonical tables, `dbt build` twice, 30/30 PASS both): `late_after_close` 47,240 =
  ground truth (write-nothing generator run); `sum(player_daily.events)` 4,952,765; sum 5,000,005
  = Silver; `revenue_daily` purchases 350,000; the second build added no Gold or Silver commit.
  126 s then 108 s; peak pipeline container memory 5,244 MiB.
