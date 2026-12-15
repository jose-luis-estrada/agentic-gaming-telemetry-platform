# M1 Lead checkpoints 1 and 3: Claude-executed evidence

- **Status: Claude-executed, Lead-reviewed; accepted by the Lead on 2026-12-14** after review of this record
  (PR #16). Lead decisions on that date are under "Lead decisions (2026-12-14)" at the end.
- **Approach:** on 2026-12-14 the Lead changed the approach for the
  remaining checkpoints to "Claude-executed, Lead-reviewed" (fast M1 closeout; M2 deferred). Claude Code ran
  the drills, diagnosed the failures and wrote this record. The Lead did not perform the troubleshooting.
  Checkpoint 2 (`game_health_daily`) was done by the Lead (PR #14).
- **When and where:** 2026-12-14 local time (container clock in UTC: 2026-12-15 06:04 to 06:59),
  `main` = `59fcd8e`, local
  Compose stack on the arm64 Mac, pipeline image built from `main`.
- **Data:** `tiny` profile or handcrafted rows only, each drill under its own prefix (`cp1_20261214`,
  `cp3k1_20261214`, `cp3k2_20261214`, `cp3s_20261214`). Nothing was deleted during the drills; the prefixes were
  removed afterwards with the Lead's approval (see "Lead decisions (2026-12-14)", item 4).
- **Canonical and dev data untouched (verified):** a read-only snapshot (file count and bytes per lake prefix,
  row count and latest Delta version per table) of canonical (`landing/`, `bronze`, `quarantine`, `silver`,
  `gold`) and of `devfresh_20261213`, taken before and after all drills, is identical (canonical: landing
  32,985 files / 301,895,188 bytes, Bronze 5,050,000 + 350,000 rows, Silver 5,000,005 + 350,000, Gold
  `late_after_close` 47,240, every table at Delta version 0).
- **Raw evidence** (scripts, logs, snapshots; outside the repo):
  `~/Archives/agentic-gaming-telemetry-platform/m1-checkpoints-1-3-2026-12-14`.

## Checkpoint 1: broken s3a configuration

### Fault
`spark.hadoop.fs.s3a.path.style.access false` (instead of `true`), a common misconfiguration against
S3-compatible stores. It was injected only into a copy of `spark-defaults.conf` at `/tmp/cp1-broken` inside the
pipeline container and used by one run through `SPARK_CONF_DIR`. The image's
`/opt/spark/conf/spark-defaults.conf` was not changed (sha256 `dd908955...` at injection, at removal and when
re-collected after the drills: `cp1_conf_and_dns.txt`), no tracked file was changed, and the copy was removed
afterwards.

```
docker exec -w /work -e SPARK_CONF_DIR=/tmp/cp1-broken telemetry-pipeline-1 \
  timeout 900 python -m telemetry.cli --prefix cp1_20261214 pipeline --profile tiny
```

### What happened (verified)
- The storage preflight passed, `generate` landed the tiny data (7.0 s, pyarrow), then `ingest player_events`
  **hung without any error for 800.6 s** and exited 1. The run stopped there; no later stage ran.
- A thread dump during the hang (SIGQUIT to the stage JVM; the image has no `jcmd`) showed the ingest thread in
  `S3AFileSystem.getFileStatus` → `AmazonS3Client.getObjectMetadata` →
  `AmazonHttpClient.pauseBeforeRetry`: the AWS SDK was sleeping between retries.
- The final error chain:
  `java.net.UnknownHostException: lake.seaweedfs: Name or service not known` →
  `SdkClientException: Unable to execute HTTP request` (handled as retryable) →
  `AWSClientIOException: getFileStatus on s3a://lake/warehouse/cp1_20261214_bronze.db` →
  Hive `MetaException` while creating the Bronze database.

### Root cause (verified, except the retry budget)
With path-style access off, s3a uses virtual-hosted addressing and puts the bucket in the host name:
`http://lake.seaweedfs:8333/...` instead of `http://seaweedfs:8333/lake/...`. Docker's DNS knows only the
service name (`getent hosts seaweedfs` → `172.22.0.2`; `getent hosts lake.seaweedfs` → not resolvable; run in
the pipeline container during the session and again after the drills, archived in `cp1_conf_and_dns.txt`), so
every request fails. The SDK treats the DNS failure as retryable and s3a adds its own retries, which is why
the stage hangs for minutes before failing. The exact retry budget was not measured (assumed: the Hadoop
3.3.4 defaults for `fs.s3a.attempts.maximum` and `fs.s3a.retry.*`).

### Why the fail-fast check did not catch it (finding F1)
`check_storage` (`src/telemetry/environment/config.py`) probes the bucket with a **pyarrow** S3 client
built from `config/environments/local.yaml` and the credential variables. It never reads
`spark-defaults.conf`, so a fault in the Spark/Hadoop s3a settings passes the preflight. The existing e2e
test covers wrong credentials (caught in under 60 s), not Spark-side settings. Review Focus 5 lists
SeaweedFS not ready, a missing bucket and wrong credentials; a Spark-side setting is outside that list, but
this fault produced the failure mode Focus 5 rules out for those causes: a hang of 800.6 s (about 13 minutes)
followed by a Java stack trace only. An analogous gap, not a violation of Focus 5 as written.
Not fixed here (no code changes in this
PR); options are in "Decisions for the Lead".

### Recovery (verified)
Same command, same prefix, without the override (the image's correct config):
rc 0 in 199 s; landing already complete, skipped; ingest 999 files / 50,500 rows (player_events) and
168 / 3,500 (purchases); gate 10 rejects; `dbt build` PASS=43; reconcile 14/14. The failed run had
registered nothing in the metastore (its `CREATE DATABASE` failed), so the rerun needed no manual fix.

| Check (tiny) | Expected | Actual |
|---|---|---|
| bronze_player_events / bronze_purchases | 50,500 / 3,500 | 50,500 / 3,500 |
| quarantine_player_events / quarantine_purchases | 10 / 0 | 10 / 0 |
| silver_player_events / silver_purchases | 49,992 / 3,500 | 49,992 / 3,500 |
| schema_drift_cutover, first_drift_ts | 0, 2026-01-03 00:00:07.691148 | same |
| late_events, late_fraction, hot_game_share | 1,250, 0.025 ± 0.005, 0.37 ± 0.02 | 1,250, 0.0250, 0.3713 |
| gold_horizon_split, gold_late_after_close, gold_purchases | 49,992, 496, 3,500 | same |

Duplicate checks on the recovered prefix: Bronze 50,500 rows = 50,500 distinct (`_source_file`,
`_source_row`); quarantine 10 = 10; Silver 49,992 = 49,992 distinct (`event_id`, `dedup_group`); Gold
`player_daily` 6,989 rows = 6,989 distinct grain keys. These numbers are the clean reference for checkpoint 3.

## Checkpoint 3: kill mid-write and rerun safety

### Existing evidence, and what it did not cover

| Covered before this checkpoint | Where | Gap |
|---|---|---|
| Process exits after the Bronze commit, before the gate; rerun completes quarantine, Bronze unchanged | `tests/integration/test_bronze.py` | A clean exit, not a SIGKILL during a write |
| `flock` freed when the holder is SIGKILLed; kept while an orphaned stage runs | `tests/unit/test_pipeline.py` | Unit level, no real stage or Delta write |
| Full tiny pipeline rerun is a no-op | `tests/e2e/test_pipeline_tiny.py` | No interruption |
| ADR-0006 empty-partition and moved-`event_date` cases | ADR-0006 "Open, Lead checkpoint 3" | Never reproduced; recovery never run |

So live drills were needed. All runs below killed **every process of the run** (orchestrator, stage Python,
Spark JVM, dbt) with SIGKILL, except K3, which killed only the orchestrator. A watcher inside the container
read S3 every 0.2 s and fired as soon as a table directory held data files but no Delta commit
(`_delta_log/*.json`), that is, during the write.

### Results (verified)

| Drill | Killed when | State after the kill | Rerun | Result |
|---|---|---|---|---|
| **K1** ingest | first Bronze write of `player_events`: 12 data files seen by the watcher, 0 commits | Bronze database exists with **no table**; 13 objects at the table location in the post-kill snapshot (presumably one more file landed between the watcher's read and the SIGKILL; assumed); lock free | rc 0, 148 s; 999 files / 50,500 rows ingested once; dbt PASS=43; reconcile 14/14 | Bronze 50,500 = 50,500 unique row keys, one commit (`0:CREATE TABLE AS SELECT`); all counts equal the reference |
| **K2** `dbt build` | model 1 of 43, `silver_player_events` first write: 5 data files, 0 commits | Bronze (v0) and quarantine (v1) committed; Silver no table | rc 0, 137 s; dbt PASS=43; reconcile 14/14 | Bronze still v0 and quarantine still v1 (rerun added no commit); Silver 49,992 = 49,992 unique identities |
| **K3** orchestrator only | `dbt build` of a rerun on the K2 prefix | dbt stage orphaned, still holding the inherited lock | second run while the orphan lived: **rc 1, `another pipeline run holds /metastore/pipeline.lock`**; orphan exited 35 s later; third run rc 0, 14/14 | ADR-0008 behaviour live; after the K2 rerun and all K3 runs, no table gained a commit (run order, including one aborted K3 attempt, in `k3_run_order.txt`) |

- The killed writes leave **unreferenced data files**: K1 13 and K2 5 `.parquet` files at the table location
  that the committed table's `inputFiles()` does not list (`orphans.txt`, re-collected after the drills against
  the final tables). Readers never see them because the Delta log does not reference them. `VACUUM` would
  remove them; not run.
- The kill-before-commit case left no metastore entry and no Delta log, and Delta created the table over the
  orphan files without error.

### ADR-0006 scenarios (verified on a handcrafted 5-event set, not at dev scale)
Handcrafted data under `cp3s_20261214` (5 events, 1 purchase). Round 1: A and M on 2026-01-01, X alone on
2026-01-02, C on 2026-01-03, all on time; `dbt build` PASS=43. Round 2 adds two later copies that win the
dedup (producer 2 > 1) inside the 72h window:
- **(i) empty partition:** X from producer 2, same `event_timestamp`, ingested +50h: the winner is past the
  48h horizon, so 2026-01-02 loses its only within-horizon row;
- **(ii) moved `event_date`:** M from producer 2 with `event_timestamp` on 2026-01-03, ingested 48h after its
  first copy: the identity moves from 2026-01-01 to 2026-01-03.

Per date (Silver / `sum(player_daily.events)` / `late_after_close` / `sum(game_health_daily.events)`):

| Date | After round 2 (incremental) | After full refresh of the four Gold models |
|---|---|---|
| 2026-01-01 | 1 / **2** / 0 / **2**: stale M | 1 / 1 / 0 / 1 |
| 2026-01-02 | 1 / **1** / 1 / **1**: stale X | 1 / 0 / 1 / 0 |
| 2026-01-03 | 2 / 2 / 0 / 2 | 2 / 2 / 0 / 2 |

- **Detection:** `assert_horizon_split` **failed on both dates** (`FAIL 2`) and `dbt build` exited 1
  (PASS=42, ERROR=1), so `make pipeline` would stop before reconcile. The stale rows stay in the Gold tables
  until the fix, because the test runs after the models are written. `assert_game_health_event_totals`
  **passed**: it compares `game_health_daily` with `player_daily`, and both were stale in the same way, so it
  cannot detect this case on its own.
- **Recovery:** the ADR-0006 command plus `--vars db_prefix` (and scratch `--target-path`/`--log-path`),
  `dbt build ... --full-refresh --select player_daily late_after_close revenue_daily game_health_daily
  --vars '{"db_prefix": "cp3s_20261214_"}'`, rc 0, PASS=30 (all Gold tests, including the three singular
  tests `assert_horizon_split`, `assert_game_health_event_totals` and `assert_revenue_counts_every_purchase`);
  every date splits correctly and the stale rows are gone. A following normal `dbt build`: PASS=43, values
  unchanged.
- The full refresh logs `ERROR HiveAlterHandler: Failed to alter table ...` followed by Spark's fallback
  warning "Could not alter schema ... in a Hive compatible way. Updating Hive metastore in Spark SQL specific
  format". It appears only when an existing Delta table is replaced; results were correct. Treated as benign.
- **Caution:** without `--vars '{"db_prefix": ...}'` the same command rebuilds the canonical Gold tables
  (`db_prefix` defaults to `""`). Hand-run dbt also does not take the single-writer lock.

### Not covered
- A kill during an **incremental** write to an existing table (append to Bronze, Silver merge, Gold
  `insert_overwrite` with changes). K1 and K2 interrupted first builds; K3 interrupted a no-op incremental
  build. Argued from the atomic Delta commit, not run.
- ADR-0004's first-ingest window (a kill between the Delta commit and the metastore registration): K1 hit the
  kill before the commit, not this window. Still argued.
- A kill during the gate's MERGE (argued in ADR-0004).
- Recovery of `devfresh_20261213` (left by an OOM-killed `dbt build` on 2026-12-13): not run, to keep the dev
  datasets unchanged (Lead constraint). It stays as it was.

## Decisions for the Lead
1. **F1, Review Focus 5 gap** (Spark-side s3a faults hang, then print a stack trace). Options: (a) lower the
   s3a retry and attempt limits in `docker/spark-defaults.conf` so such a fault fails in seconds; (b) wrap the
   first Spark storage access in each stage so the error names endpoint and bucket; (c) document it as a known
   M1 limitation in the Task 10 runbook. Recommendation: (c) for v0.1.0, with (a) as a small follow-up if you
   want the "never a hang" criterion met for Spark-side faults too.
2. **Checkpoint status:** accept checkpoints 1 and 3 as Claude-executed, or name the parts you want to redo.
3. **ADR follow-ups after acceptance** (status notes only, per ADR-0001): ADR-0004 "open acceptance criteria"
   and ADR-0008 recovery → evidenced here; ADR-0006 "Recovery (unverified)" and "Open, Lead checkpoint 3" →
   reproduced and verified here on a handcrafted 5-event set (not at dev scale), including that
   `assert_game_health_event_totals` does not detect the case. The ADR-0006 recovery command should then show
   `--vars '{"db_prefix": ...}'` for prefixed runs, so nobody rebuilds canonical Gold by accident.
4. **CLAUDE.md** still lists checkpoints 1 and 3 as "never done by the agent". This change of approach is
   recorded here; whether to reword CLAUDE.md is your call.
5. **Cleanup** of the four drill prefixes (lake `_it/<prefix>/` and `<prefix>_*.db`), when you want it.

## Lead decisions (2026-12-14)
After reviewing this record (PR #16, merged as `3049d2f`), the Lead decided:
1. **Checkpoints 1 and 3 accepted** as Claude-executed, Lead-reviewed. The Lead did not execute the
   troubleshooting. Recorded as an M1-closeout-only exception in `CLAUDE.md`.
2. **F1 is a known limitation of v0.1.0:** a fault in the Spark-side s3a settings is not caught by the
   storage preflight and can hang a stage for minutes before a Java stack trace. Retry tuning and a
   Spark-specific preflight are deferred until after M1.
3. **ADRs updated** with the verified outcomes, tested and untested cases kept apart: ADR-0004, ADR-0006
   (including the prefix-safe recovery command) and ADR-0008, as dated, Lead-directed notes next to the
   original text (ADR-0001: the decisions themselves are unchanged).
4. **Drill prefixes cleaned up** (done 2026-12-14, exact names): the 16 metastore databases
   `cp1_20261214_*`, `cp3k1_20261214_*`, `cp3k2_20261214_*`, `cp3s_20261214_*` (bronze, quarantine, silver,
   gold) dropped, and their 20 lake paths (`lake/_it/<prefix>/`, `lake/warehouse/<prefix>_<layer>.db/`,
   including the empty directory entries SeaweedFS keeps) deleted. Canonical data and `devfresh_20261213`
   are unchanged (snapshots before and after identical, archived); no other dataset was touched. Archived
   after the cleanup: no drill database or file left (`inventory_mid.json`) and no drill directory entry
   left, 189 entries under `_it` and 394 under `warehouse` (`lake_entries_after_cleanup.txt`, re-collected
   read-only). The counts before the directory removal (193 and 410) were observed in the session but not
   archived as files.
