# 0004. Bronze ingest and quarantine idempotency

- Status: Accepted (Lead, 2026-12-08: keep the full-scan gate for M1; incremental validation
  deferred to the post-M1 scalability evaluation). Kill recovery updated with Lead checkpoint 3
  results (Claude-executed, Lead-reviewed; Lead-directed update, 2026-12-14).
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
- **Kill recovery, verified** (test, see Verification): a process that exits after the Bronze
  commit and before the gate; the rerun ingests no file, the gate inserts the missing rejects,
  and Bronze's rows and Delta version are unchanged.
- **Kill recovery, argued (not run):** a kill before or during the ingest commit leaves Bronze
  unchanged (a Delta commit is atomic) and the rerun reads the same files; a kill during the
  gate's MERGE leaves quarantine at its previous version (one commit) and the rerun completes it.
  - *Update 2026-12-14 (Lead-directed), tested:* a SIGKILL of the whole run during the first
    ingest's write (12 data files, no Delta commit) left no table in the metastore and no Delta
    log; the rerun created the table over the leftover files and ingested every file once
    (tiny: 50,500 rows = 50,500 unique row keys, one commit). The leftover files stay on storage,
    unreferenced by the log. A SIGKILL during `dbt build` left Bronze and quarantine without a
    new commit on rerun. Evidence: [M1 checkpoints evidence](../agentic-log/m1-checkpoints.md).
  - *Still argued, not run:* a kill during an append to an existing Bronze table, and a kill
    during the gate's MERGE.
- **Known window, argued (not run):** the first ingest of a source creates the table
  (`saveAsTable`, a Delta commit followed by metastore registration). A kill between the two
  leaves data at the table location without a metastore entry; the rerun is expected to fail
  rather than re-ingest, and would need a manual fix. Later ingests append to a registered table
  and are not affected.
  *Update 2026-12-14:* still not run; checkpoint 3's kill landed before the commit, not in this
  window.
- **Open acceptance criteria:** spec section 9 (M1) "a run killed mid-write recovers on rerun" is not
  met by this ADR's evidence alone. It stays open until Lead checkpoint 3 (kill a run mid-write
  and prove rerun safety) and the Task 8 end-to-end rerun checks.
  *Update 2026-12-14 (Lead-directed):* met for the tested cases above by Lead checkpoint 3
  (Claude-executed, accepted by the Lead on 2026-12-14); the untested cases stay argued.
- **What is ingested** (argued from the Spark read API; only the manifest refusal is tested):
  once the manifest exists, every `*.parquet` under
  `landing/<source>/` not yet in Bronze is ingested, including files landed later (they are new
  data, not duplicates). The read applies the contract schema: a contract column missing from a
  file reads as null (and fails a row rule if one applies); a column not in the contract is not
  read. Schema drift beyond the contract is therefore not detected here.
- `(_source_file, _source_row)` is unique in Bronze as long as stages are not run concurrently
  (single-writer rule); concurrent ingests of one source could both append the same file.
- Every ingest collects the distinct `_source_file` values (~31k for dev) to the driver; fine at
  M1 scale, a known limit for the post-M1 50M/500M profiles.
- A MERGE that inserts nothing writes no Delta commit, so the gate counts quarantine rows before
  and after instead of reading commit metrics. The gate's `checked` count and its MERGE read
  Bronze separately; they agree under the single-writer rule.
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
  - landing without manifest: refused;
  - incremental: a new file after a complete run is ingested alone, and its rejects are inserted
    although they share a `_source_row` or an `event_id` with existing rejects. With the MERGE
    key reduced to `_source_row` the test fails (0 of 2 inserted), and with `event_id` it fails
    (1 of 2).
- dev through `python -m telemetry.cli` (generate, ingest, gate, then ingest and gate again):
  `bronze.player_events` 5,050,000 rows, 5,050,000 unique row keys, 30,968 files, 5,000,000
  distinct `event_id`, one Delta commit; `bronze.purchases` 350,000; quarantine 0 (dev seeds no
  invalid rows); the reruns added no commit.
