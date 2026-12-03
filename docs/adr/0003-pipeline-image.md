# 0003. Pipeline image and locked dependencies

- Status: Proposed
- Date: 2026-12-03

## Context
M1 PR 2 turns the ADR-0002 spike into the project's real pipeline image, with one locked dependency set shared
by local development and the image (Lead decision D5). ADR-0002 left follow-ups: put the jar checksums in code,
state that hadoop-aws matches pyspark's bundled Hadoop, and pin dbt and the runtime packages exactly. While
preparing D5, two facts changed the dbt and mypy pins:
- dbt-core 1.12.x (ADR-0002 recorded 1.12.7) depends on `dbt-core-experimental-parser`. That package is a source
  distribution only, and its build backend downloads a native wheel from GitHub Releases at install time
  (checked against SHA-256 values in the sdist). Every `uv sync`, image build and CI run would fetch a binary
  from outside PyPI and outside `uv.lock`'s own hashes.
- dbt-core 1.11.17 requires `pathspec<0.13`, while mypy 2.x requires `pathspec>=1.0`, so dbt-core 1.11.17 and the
  M0 dev pin mypy 2.4.1 cannot share one lock.

## Decision
- **Runtime pins** (`pyproject.toml`, exact; every transitive package locked with hashes in `uv.lock`):
  pyspark 3.5.3, delta-spark 3.3.2, dbt-core **1.11.17** (supersedes ADR-0002's 1.12.7), dbt-spark[session] 1.11.1,
  dbt-adapters 1.24.6, dbt-common 1.39.0, pydantic 2.13.5, pyyaml 6.0.3, numpy 2.4.6, pyarrow 25.0.1.
  For the new packages we chose the newest patch of a mature line, not the newest release.
- **Dev pins:** types-PyYAML 6.0.12.20261030; **mypy 1.19.1** (replaces 2.4.1, Lead decision, option A). mypy
  `strict = true` and its file scope are unchanged. pyarrow ships no type information, so `pyarrow.*` alone gets
  `ignore_missing_imports`; every other package is type-checked (pyspark and delta ship types).
- **One lock for local and image:** the image runs `uv sync --frozen --no-install-project` from the same
  `uv.lock`; the project source is bind-mounted at `/work` (`PYTHONPATH=/work/src`).
- **Image** (`docker/pipeline.Dockerfile`): every base image pinned by digest (Temurin 17 JRE, uv 0.13.10);
  Python 3.12.16 via uv. The four jars are downloaded from Maven Central and checked against SHA-1 values
  **written in the Dockerfile** (ADR-0002 values), not fetched `.sha1` files.
- **Spark config** lives in `docker/spark-defaults.conf` via `SPARK_CONF_DIR`, shared by PySpark and the dbt
  session: Delta extensions, s3a path-style to `http://seaweedfs:8333` with environment-variable credentials,
  Derby metastore at `/metastore`, driver memory 4g.
- **Compose** (`compose.yaml`): SeaweedFS 4.55 by digest (1g limit) and the pipeline (6g limit). Credentials come
  from `--env-file $(ENV_FILE)`; `ENV_FILE` is `.env` when it exists, otherwise the dummy `.env.example` (D1).
  `make bucket` creates `lake` idempotently.
- `make test` runs unit tests only; `make test-integration` runs `pytest -m integration` in the container.

## Alternatives
- dbt-core 1.12.7 (ADR-0002): spike-verified, but brings the install-time binary download. Rejected (D5).
- Keep mypy 2.4.1 and override pathspec for dbt-core (uv override): hides a declared incompatibility. Rejected.
- Separate lock files for image and local: reverses D5. Rejected.
- `pyarrow-stubs` instead of the mypy override: a new dependency outside the approved set. Not taken.

## Consequences
- Easier: one lock, no install-time downloads outside PyPI; jar integrity is checked against values under review.
- Harder: dbt-core 1.11 is one minor behind the newest line; moving to 1.12 later means re-opening the parser
  question. mypy stays on 1.19.x until dbt-core allows pathspec 1.x.
- pyarrow calls are not type-checked.
- The image is 5.58 GB (arm64), above the ~5.3-5.4 GB estimate: it holds the JRE, Python, pyspark (with jars),
  dbt and the dev tools (one lock).
- Not yet verified on amd64; the CI integration job (M1 PR 9) is the amd64 proof.

## Verification
All on the arm64 Docker Desktop host (about 7.75 GiB), branch `feat/pipeline-image`.
- Resolution: `uv lock` resolves 79 packages for all groups in one universal lock; no
  `dbt-core-experimental-parser` in `uv.lock`. `make check` passes with mypy 1.19.1 strict.
- Build: `make up` built the image in 2 min 10 s; all four `sha1sum -c` checks printed `OK`. In the image:
  Python 3.12.16, OpenJDK 17.0.21, `hadoop-client-api-3.3.4.jar` and `hadoop-client-runtime-3.3.4.jar` bundled by
  pyspark (matching hadoop-aws 3.3.4), `dbt --version` 1.11.17, adapter spark 1.11.1. The Spark 3.5.3 Maven
  parent POM declares Hadoop 3.3.4 and Scala 2.12, and the delta-spark 3.3.2 POM depends on Spark 3.5.3.
- `make bucket` run twice: created `lake` once, then no-op (exit 0).
- `make test-integration`: 4 passed in 138 s.
  - Delta on SeaweedFS: 1,000 rows written and read; MERGE gives 1,500 (500 `a`, 1,000 `b`); history
    `MERGE`, `WRITE`.
  - Derby metastore: a table created by one process is read (42 rows) by a second, sequential process.
  - pyarrow 25.0.1 parquet (two files, 10,000 rows, 3,000-row row groups, nulls, UTC microsecond timestamps) read by
    Spark: every `_metadata.row_index` equals the written position and restarts at 0 per file; values match.
  - dbt incrementals, two `dbt build` runs: `merge` yields exactly ids 1-50 `a` and 51-150 `b` (latest Delta
    operation `MERGE`); `insert_overwrite` with `partition_by=['p']` replaces only partition 2 (exact rows:
    partitions 1 and 3 unchanged, partition 2 = the 5 new rows).
- Peak memory by `docker stats`, sampled every second during the integration run: pipeline 3,985 MiB, SeaweedFS
  281 MiB.
