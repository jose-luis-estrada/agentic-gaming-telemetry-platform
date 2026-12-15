# 0008. Single writer and stage ordering

- Status: Accepted (Lead, 2026-12-13). Recovery verified in Lead checkpoint 3 (Claude-executed,
  Lead-reviewed; Lead-directed update, 2026-12-14).
- Date: 2026-12-12

## Context
OSS Delta on s3a uses `S3SingleDriverLogStore`, which is safe only when one Spark driver (JVM)
writes at a time across the whole lake, not per table (spec section 6). The embedded Derby
metastore also allows a single process. Ingest, the quality gate, `dbt build` and reconcile
each start their own JVM, so stages must run strictly in sequence. Earlier ADRs depend on that
and left the enforcement to plan Task 8:
- [ADR-0004](0004-bronze-idempotency.md) and [ADR-0007](0007-bronze-clock-guard.md): concurrent
  ingests of one source could append the same file twice or defeat the clock guard;
- [ADR-0005](0005-silver-dedup.md): dbt must run after the gate, because a row quarantined
  after it reached Silver is never removed.

The Lead approved the approach on 2026-12-12 (decisions D2 and D3): enforce the order and the
single writer in the orchestrator, test them, and add no extra full Bronze scan.

## Decision
- `python -m telemetry.cli pipeline --profile P` (`make pipeline`) is the one supported way to
  run the pipeline. `telemetry.pipeline.plan` fixes the order: generate → ingest
  (player_events, purchases) → gate (player_events, purchases) → `dbt build` →
  `dbt docs generate` → reconcile. Each stage is its own process; the run stops at the first
  non-zero exit code and returns it, so dbt never runs after a failed gate.
- The run holds an exclusive, non-blocking `fcntl.flock` on `/metastore/pipeline.lock` for its
  whole duration. A second `pipeline` run fails at once with `WriterBusy` ("another pipeline run
  holds /metastore/pipeline.lock") and exit code 1, before any stage starts. The lock's file
  descriptor is passed to every stage process (`pass_fds`), and a `flock` belongs to the open
  file shared by all of them: the kernel releases it only when the orchestrator and every stage
  holding it have exited. A killed run therefore leaves no stale lock, and killing only the
  orchestrator cannot admit a second writer while an orphaned stage still writes. The run never
  unlocks explicitly (`LOCK_UN` would release the lock for those stages too); leaving the block
  only closes the orchestrator's own descriptor.
- The embedded Derby metastore is a second, cruder guard: it refuses a second Hive-enabled
  JVM on the same `metastore_db` (assumed, not tested here).
- **Memory budget:** stages run one at a time, so one stage JVM has the 6 GiB pipeline container
  (`compose.yaml`) to itself: `spark.driver.memory 3g` and `-XX:MaxDirectMemorySize=1g` in
  `docker/spark-defaults.conf`. This replaces the 4g of [ADR-0003](0003-pipeline-image.md): with
  it, the first `dbt build` of a fresh dev run was OOM-killed by the container (Lead decision,
  2026-12-13). The integration suite's long-lived Spark session uses a 1 GiB heap, because each
  dbt test starts a second JVM next to it and `SparkSession.stop()` does not end the JVM.
  SeaweedFS keeps its 1 GiB limit with a Go soft limit (`GOMEMLIMIT: 700MiB` in `compose.yaml`):
  without it, a fresh dev `dbt build` got SeaweedFS OOM-killed (2026-12-13). The soft limit makes
  that kill less likely; it was verified on one fresh dev run and one rerun (see Verification, Memory;
  PR #15), not guaranteed.
- No runtime "every Bronze row is gated" precondition before dbt: it would cost another Spark
  start and a full Bronze scan (Lead D3).

## Alternatives
- **Ordering through `make` only** (the spec's minimum): no protection against two concurrent
  `make pipeline` runs, and the order would live in a Makefile, where it cannot be unit-tested.
- **A lock file created and deleted by the run** (`O_EXCL`): a killed run leaves a stale lock
  that someone must delete by hand. `flock` is released by the kernel.
- **A lock on the host** (`flock(1)` around `docker compose exec`): macOS ships no `flock`, and
  the lock would not cover runs started inside the container.
- **A runtime precondition that the gate is complete:** rejected above (Lead D3).
- **Delta conditional writes / a multi-writer LogStore:** an M5 question (spec section 6).

## Consequences
- Two `make pipeline` runs can no longer interleave writes.
- **Limitations (documented, accepted):**
  - Stages run by hand (`make shell`, then `python -m telemetry.cli ingest|gate|reconcile` or
    `dbt build`) do not take the lock. Whoever runs them owns the ordering.
  - The lock is local: it serializes runs inside one pipeline container, through a file on its
    `/metastore` volume. It does nothing for another container, another host, CI or a cloud
    run. Airflow takes over in M2 (max one active run plus a pool, spec section 6).
  - `make test-integration` and `make test-e2e` do not take it either; run them one at a time
    (they already share the single-process Derby metastore).
  - The lock is advisory: any process that ignores it is not stopped by it.
  - A stage's own children inherit the lock only if they keep the fd open. The Spark JVM of an
    ingest, gate, reconcile or dbt-spark session exits with its Python process, so the Python
    stage process holding the fd is the one that matters (argued, not tested).
- Recovery after a run killed mid-write is a rerun of `make pipeline` once no stage is still
  running (a rerun before then fails with `WriterBusy`): the lock is free, the
  landing guard resumes an interrupted generation, and every stage is idempotent
  (ADR-0004, ADR-0005, ADR-0006). The live drill is Lead checkpoint 3.
  *Update 2026-12-14 (Lead-directed), tested on tiny:* SIGKILL of the whole run during a Bronze
  write and during `dbt build`: the lock was free at once and each rerun reached 14/14 with the
  clean-run counts. SIGKILL of the orchestrator alone during `dbt build`: the orphaned stage kept
  the lock, a second run exited 1 with `WriterBusy`, and a run after the orphan exited passed
  14/14. Evidence: [M1 checkpoints evidence](../agentic-log/m1-checkpoints.md).

## Verification
- Unit (`tests/unit/test_pipeline.py`): stage order; both gates before `dbt build`; a failing
  stage stops the run with its exit code and nothing after it runs; the lock refuses a second
  holder in the same process and in another process, and is free again after the holder is
  killed with SIGKILL; after the orchestrator is SIGKILLed while a stage process runs, the lock
  stays busy until that stage exits (added after review round 1 of PR #15).
- Unit (`tests/unit/test_cli.py`): `pipeline` runs the planned stages inside the lock; a busy
  lock exits 1 without running a stage.
- End to end (`tests/e2e/test_pipeline_tiny.py`, inside the container): while a tiny pipeline
  holds the lock, a second `pipeline` run exits 1 naming `/metastore/pipeline.lock`; the first
  run then completes, logs the eight stages in order and passes all 14 reconcile checks; a
  full rerun changes no layer count. Passed on 2026-12-12 (`make test-e2e`: 2 passed, 310 s).
- Memory (2026-12-13, at the settings above):
  - `make test-integration`: 20 passed in one run (1,086 s); pipeline container peak
    anonymous memory 4.80 GiB. `make test-e2e`: 2 passed (307 s).
  - Fresh dev run (`make pipeline PROFILE=dev PREFIX=devfresh_20261213b`): rc 0 in 535 s
    (`dbt build` 152.5 s), 14/14 checks, pipeline peak 4.15 GiB anonymous.
  - Full rerun: rc 0 in 240 s; landing skipped, no new files, check values identical.
  - Neither container was OOM-killed. SeaweedFS idles near its soft limit (~677 MiB
    anonymous), so its headroom is the smallest in the stack.
