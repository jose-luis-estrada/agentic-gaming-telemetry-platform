# 0007. Bronze ingestion clock guard

- Status: Accepted (Lead, 2026-12-08)
- Date: 2026-12-08

## Context
Silver's incremental watermark ([ADR-0005](0005-silver-dedup.md)) recomputes identities with a
Bronze `_ingested_at` later than the latest `_bronze_ingested_at` already in Silver. Ingest
([ADR-0004](0004-bronze-idempotency.md)) stamps `_ingested_at` from the pipeline clock. If the
clock goes backwards, or two runs get the same stamp, the newly landed rows sit at or below the
watermark and Silver skips them without an error. The Lead asked (2026-12-08) for a guard that
fails explicitly before writing, in the Task 7 PR as a separate commit.

## Decision
- Before reading landing file contents or writing, `ingest` reads the latest `_ingested_at` in
  `bronze.<source>` and calls `require_later_clock(now, latest)`. It raises `ClockNotAdvanced`
  unless `now` is strictly later. An empty or new table passes.
- The check runs after the "no new files" early return, so a rerun with nothing to ingest is
  still a no-op.
- `ingest` takes an optional `now` so tests can set the stamp; production uses the current
  UTC time.
- This adds a precondition to ADR-0004's ingest. ADR-0004's decision stands unchanged.

## Alternatives
- Delta-version watermark (Silver tracks Bronze table versions instead of timestamps): does not
  depend on the clock, but changes the Silver design. Deferred until after M1 (Lead,
  2026-12-08).
- Clamp the stamp to `latest + 1 µs` instead of failing: hides a clock fault and writes a
  misleading `_ingested_at`. Not taken.
- No guard, documented only: the failure is silent data loss in Silver. Not taken.

## Consequences
- A wrong clock stops ingest with an error that names both times, rather than losing rows
  silently.
- A run stamped with a far-future clock blocks later ingests until real time passes that stamp.
  Recovery is a manual decision (the error message shows the stamp).
- One extra aggregate over `_ingested_at` per ingest. Revisit with the post-M1 scalability
  evaluation.
- Concurrent ingests are not covered: stages are single-writer, enforced in Task 8.

## Verification
Commit `e6d4229` on branch `feat/gold` (PR #13).
- Unit, `tests/unit/test_bronze_helpers.py`: `test_clock_guard_needs_a_time_later_than_every_bronze_row`
  (equal and 1 µs earlier raise, 1 µs later passes) and
  `test_clock_guard_passes_on_an_empty_bronze_table`.
- Integration, `tests/integration/test_bronze.py::test_ingest_refuses_an_equal_or_earlier_clock_before_writing`:
  equal and 1 µs earlier stamps are refused with Bronze row count and Delta version unchanged;
  1 µs later appends.
- RED check: with the guard call replaced by `pass`, the integration test failed; restored, it
  passed.
