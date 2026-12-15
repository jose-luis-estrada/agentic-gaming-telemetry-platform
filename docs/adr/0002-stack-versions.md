# 0002. Stack versions

- Status: Accepted; the dbt-core pin is superseded by [0003](0003-pipeline-image.md)
- Date: 2026-11-29

## Context
M1 needs one exact, working combination of the local lakehouse stack: SeaweedFS (S3), Spark in
local mode, Delta Lake, and dbt-spark in session mode, on Apple Silicon (arm64, Docker Desktop
with about 7.75 GiB and 10 CPUs). Version mismatches between Spark, Delta, and hadoop-aws fail
at runtime, so we ran a throwaway spike (branch `spike/stack-versions`, never merged) to find a
combination that works end to end. Spark 4.0 / Delta 4.0 was deliberately not attempted (Lead
decision), so Spark 3.5 is the only line tested.

## Decision
Use this stack, which passed every spike step:

| Component | Version / pin |
|---|---|
| Base image | `eclipse-temurin:17-jre@sha256:541b08fc7f494edf14e436ff6bfb55767e4a115c87bfc547b8c5de957b58737f` (OpenJDK 17.0.21, arm64) |
| Python / uv | Python 3.12.16 via uv 0.13.10 (`ghcr.io/astral-sh/uv:0.13.10`, binary copied in) |
| Spark | `pyspark==3.5.3` (py4j 0.10.9.7), local mode |
| Delta | `delta-spark==3.3.2` (PyPI) plus Maven jars `delta-spark_2.12-3.3.2`, `delta-storage-3.3.2` |
| S3 connector | `hadoop-aws-3.3.4.jar` and `aws-java-sdk-bundle-1.12.262.jar` (the version hadoop-aws 3.3.4 declares in hadoop-project) |
| dbt | `dbt-core==1.12.7`, `dbt-spark==1.11.1` (`[session]` extra), `method: session`. These were chosen by the resolver (requirements were unpinned) and recorded from `pip freeze` in the image; M1 must pin them exactly (with `dbt-adapters==1.24.6`, `dbt-common==1.39.0`) |
| Object store | `chrislusf/seaweedfs:4.55` (multi-arch, index digest `sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9`), run as `weed server -s3` |

Jar SHA-1 (each verified at build against Maven Central's `.sha1`):
- hadoop-aws-3.3.4: `a65839fbf1869f81a1632e09f415e586922e4f80`
- aws-java-sdk-bundle-1.12.262: `02deec3a0ad83d13d032b1812421b23d7a961eea`
- delta-spark_2.12-3.3.2: `07fff11b74e7284eec27fe106f31c95b3acc8018`
- delta-storage-3.3.2: `e24b01486ee7a26df8a2735eb186f4ee1821fc9e`

Configuration that mattered:
- `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`,
  `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`.
- s3a: endpoint `http://seaweedfs:8333`, path-style access, SSL off, credentials from the
  standard `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` env vars via
  `EnvironmentVariableCredentialsProvider`. The same env vars, passed to the SeaweedFS
  container, create its S3 identity (anonymous requests get 403).
- Embedded Derby metastore at `/metastore` on a named volume, with `enableHiveSupport()`.
- The S3 bucket (`lake`) must exist first. We created it with
  `weed shell` (`s3.bucket.create -name lake`).
- The SeaweedFS healthcheck must use `127.0.0.1` (the S3 port is IPv4 only inside the
  container) and accept any HTTP status, because an unauthenticated request returns 403.

Pin pyspark to exactly 3.5.3, not the latest 3.5.x (see below).

## Alternatives
- `pyspark==3.5.6` with `delta-spark==3.3.2`: failed on `CREATE OR REPLACE TABLE ... AS` (below).
  Observed: pyspark 3.5.6 fails, 3.5.3 passes; 3.5.4 and 3.5.5 were not tested. Assumption (not
  verified): Delta 3.3.x was built and tested against an earlier 3.5.x patch.
- Spark 4.0 / Delta 4.0: not tried, by Lead decision. Revisit later with its own ADR.
- Working around the failure in dbt by overriding `create_table_as` to drop `OR REPLACE`:
  not needed once Spark is pinned to 3.5.3, so not pursued.

## Consequences
- Easier: one verified set of versions, with checksums, for M1 to build against.
- Harder: Spark is held at 3.5.3 (the newest patch observed to work) behind newer 3.5.x patches until Delta publishes a release
  tested against them. Any Spark bump must re-run the spike checks.
- Known limitations:
  - Single-driver Delta on s3a: no `spark.delta.logStore` is set, so the default S3 single-driver
    log store gives no mutual exclusion. Only one Spark driver may write to the lake at a time
    (stages must run sequentially); multi-writer would need e.g. a DynamoDB-backed log store.
  - Verified on arm64 only: the images and jars are not proven on amd64 (GitHub CI runners).
    M1's CI integration job must re-run these checks on amd64.
    *Update 2026-12-15 (Task 10), verified:* the CI `integration` job builds the same Dockerfile on
    the amd64 runner (image `linux/amd64`) and passes the integration suite, including
    `test_stack_smoke` and `test_dbt_incremental_compat`, 20/20, plus the tiny end-to-end pipeline
    (CI runs 49488633456 (`e006f02`) and 49493881937 (`86c24ab`), PR #18). It now runs on every PR as a required check.
  - dbt session mode runs Spark inside the dbt process. It is a dev and CI convenience only,
    not a production execution model.
  - Embedded Derby is single-process: two Spark processes cannot hold the metastore at the same
    time. The spike's "separate PySpark process" check ran only after dbt had exited. Anything
    needing concurrent access must move to a networked metastore or a different catalog.
  - The spike used local-mode Spark with `spark.driver.memory=2g`. Larger data volumes are untested.
  - SeaweedFS 4.55 logs `Failed to load IAM configuration: no signing key found for STS service`
    at startup. S3 requests with static keys still worked, but this is unreviewed.
  - The image is large: 5.27 GB uncompressed (JRE, Python 3.12, pyspark, dbt, and the jars).

## Verification
All run on the arm64 Docker Desktop host from `spike/compose.yaml` on branch
`spike/stack-versions` (commit `639f38c`).

1. `docker compose up -d --build`: image built, all four jar SHA-1 checks passed, both services
   reached healthy (SeaweedFS after the healthcheck fix below).
2. `spike/scripts/delta_smoke.py`: wrote 1,000 rows to `s3a://lake/spike/t`, read back 1,000,
   ran `MERGE` (500 updates, 500 inserts) giving 1,500 rows. `DESCRIBE HISTORY` showed versions
   `WRITE` (0) and `MERGE` (1). Output: `COUNTS 1000 1500 ... SMOKE OK`.
3. `dbt build` twice over the table (`incremental`, `file_format: delta`, `merge`):
   run 1 created the table (9.1 s), run 2 ran `merge into ... when not matched then insert *`
   (7.4 s). Both completed successfully.
4. A separate PySpark process with Hive support listed `default.spike_inc` and counted 1,500 rows,
   so the Derby metastore on the volume is shared across processes (sequentially). The volume
   also kept earlier probe tables across a container recreate.
5. Peak memory by `docker stats` sampled each second across both dbt builds and the read:
   pipeline container 1.47 GiB (1506 MiB), SeaweedFS 246 MiB. About 1.7 GiB in total, well
   inside the 7.75 GiB Docker budget.

Failures hit, in order:
- SeaweedFS reported `unhealthy` with the first healthcheck (`wget http://localhost:8333/`):
  `wget: can't connect to remote host: Connection refused`. `localhost` resolved to `[::1]`;
  the server listens on IPv4 only. With `127.0.0.1` the server answered `HTTP/1.1 403 Forbidden`
  (auth is on), so the check is `curl -s -o /dev/null http://127.0.0.1:8333/`, which succeeds
  on any HTTP response.
- With `pyspark==3.5.6` and `delta-spark==3.3.2`, `dbt build` failed on the first run, and a
  direct `create or replace table default.p1 using delta as select ...` failed the same way:
  `Table spike_inc does not support truncate in batch mode.; OverwriteByExpression
  RelationV2[id#17L, v#18] spark_catalog.default.spike_inc spike_inc, true, false`.
  Plain `create table ... as select` worked, and dropping `location_root` made no difference.
  Pinning `pyspark==3.5.3` fixed it with no other change (the `create or replace` probe passed).
  I did not test 3.5.4 or 3.5.5, so the exact breaking release is unknown.
- Lint: the repo's pre-commit hooks (ruff E501) failed on the spike script at first commit.
  Fixed by wrapping the line. No hooks were skipped.
