# 0004. Bronze ingest and quarantine idempotency

- Status: Proposed
- Date: 2026-12-08

## Context
Spec section 5 requires that Bronze keep every landed row with lineage, that nothing is dropped
silently, and that rerunning any stage is a no-op on row counts. Lead decision D3 requires that
rejects are matched to Bronze per row, never on business keys. Delta on s3a is single-writer
(spec section 6), so stages run strictly in sequence. The generator writes `_manifest.json` last
(plan Task 4), so a landing without it may be incomplete. A run can be killed at any point
(Review Focus 2; Lead checkpoint 3 is the live drill).

## Decision
- **Row identity:** (`_source_file`, `_source_row`), the landing file URI from
  `_metadata.file_path` and the row's position from `_metadata.row_index`. Landing files are
  immutable, so the pair names one landed row forever.
- **Ingest** (`telemetry.ingestion.bronze.ingest`):
  - refuses a landing without `_manifest.json` (`LandingIncomplete`);
  - lists the source's landing parquet files and keeps those whose URI is not yet a
    `_source_file` in `bronze.<source>`;
  - reads them with the contract schema (all columns nullable, `event_date` from the partition
    path) and appends them in **one** Delta commit, adding `_source_file`, `_source_row`,
    `_ingested_at` and `_run_id`, partitioned by `event_date`.
- **Gate** (`telemetry.quality.gate.apply_gate`):
  - evaluates the contract's row rules on all Bronze rows;
  - MERGEs the failing rows into `quarantine.<source>` on (`_source_file`, `_source_row`) with
    insert-when-not-matched only, adding `_reject_rule` (comma-separated failed rules, contract
    order), `_rejected_at` and `_run_id` (the gate run);
  - Bronze is never modified by the gate.

## Alternatives
- Ingest tracking table (file log) instead of reading `_source_file` from Bronze: a second
  write that can disagree with Bronze after a kill. Not taken.
- Delta `MERGE` into Bronze on the row identity: same result, but a full Bronze join on every
  ingest. Not needed while files are the unit of idempotency.
- Gate only "rows not yet gated" (plan wording): needs a gate watermark or log table. Gating all
  Bronze rows with an insert-only MERGE is simpler and idempotent; at dev scale it takes ~20 s.
  Revisit only if it becomes a measured problem.
- Business-key matching for rejects: excluded by D3.

## Consequences
- **Kill recovery:** a kill before the ingest commit leaves Bronze unchanged, and the rerun
  reads the same files. A kill after the ingest commit and before (or during) the gate leaves
  Bronze complete; the rerun ingests no file and the gate inserts the missing rejects. A MERGE is
  one Delta commit, so quarantine is never half-written.
- `(_source_file, _source_row)` is unique in Bronze as long as stages are not run concurrently
  (single-writer rule); concurrent ingests of one source could both append the same file.
- Every ingest collects the distinct `_source_file` values (~31k for dev) to the driver; fine at
  M1 scale, a known limit for the post-M1 50M/500M profiles.
- A MERGE that inserts nothing writes no Delta commit, so the gate counts quarantine rows before
  and after instead of reading commit metrics.
- Quarantine drops Bronze's `_run_id` (the ingest run) and records the gate run instead.

## Verification
All in the pipeline container on the arm64 host, branch `feat/bronze-quality`.
- `tests/integration/test_bronze.py` (tiny landing on SeaweedFS):
  - Bronze 50,500 rows with 50,500 unique (`_source_file`, `_source_row`); purchases 3,500;
  - second ingest: 0 files, 0 rows; gate: 50,500 checked, 10 quarantined (all
    `not_null_event_timestamp`); second gate: 0; clean + rejects = total;
  - kill after the Bronze commit, then rerun: quarantine 10, Bronze rows and Delta version
    unchanged;
  - D3: two copies of one event_id, one with a null timestamp: only that copy is quarantined;
    null `ingestion_timestamp` and both-null rows carry the right rule names;
  - landing without manifest: refused.
- dev through `python -m telemetry.cli` (generate, ingest, gate, then ingest and gate again):
  `bronze.player_events` 5,050,000 rows, 5,050,000 unique row keys, 30,968 files, 5,000,000
  distinct `event_id`, one Delta commit; `bronze.purchases` 350,000; quarantine 0 (dev seeds no
  invalid rows); the reruns added no commit.
