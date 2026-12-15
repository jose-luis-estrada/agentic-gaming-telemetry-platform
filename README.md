# Agentic Gaming Telemetry Platform

A local lakehouse for gaming telemetry: synthetic events land as Parquet on an S3-compatible store
(SeaweedFS), PySpark ingests them into Delta Bronze tables and quarantines invalid rows, dbt builds
deduplicated Silver and daily Gold tables, and a reconcile step checks every layer against the
generator's ground truth. It is also an exercise in agent-assisted engineering: a coding agent
implements under explicit guardrails, and a human Lead reviews and merges. That workflow is
documented as evidence in [`docs/agentic-log/`](docs/agentic-log/README.md).

## Status

**M1 (Replicate slice, `v0.1.0`) is complete** pending the release tag. The whole pipeline runs
locally in Docker and in CI on amd64. M2 (Airflow orchestration) has not started.
See [Known limitations](#known-limitations).

## Architecture in one picture

```
make <target> ─► docker compose
  ├─ seaweedfs  S3 API (path-style), bucket "lake", named volume
  └─ pipeline   Java 17 + Python 3.12; Spark local[*] + Delta 3.3; dbt-spark (session)
       generate ─► s3a://lake/landing/<source>/event_date=.../*.parquet  + _manifest.json
       ingest   ─► bronze.<source>       (PySpark; every landed row, with lineage)
       gate     ─► quarantine.<source>   (PySpark; rows failing the YAML contract rules)
       dbt build─► silver.* (dedup, incremental merge) ─► gold.* (daily, 48h horizon) + tests
       reconcile─► 14 checks against the manifest's ground truth; non-zero exit on mismatch
```

Details, layer guarantees and the PySpark/dbt boundary:
[docs/architecture/m1.md](docs/architecture/m1.md).

## Prerequisites

- Docker Desktop (or Docker Engine with Compose v2) with **about 8 GB of memory** for containers:
  the pipeline container is limited to 6 GiB and SeaweedFS to 1 GiB.
- `make` and `git`.
- About 10 GB of free disk: the pipeline image is about 5.6 GB, plus the lake.
- For development only (lint, types, unit tests on the host): [uv](https://docs.astral.sh/uv/).

## Quick start

```bash
git clone https://github.com/jose-luis-estrada/agentic-gaming-telemetry-platform.git
cd agentic-gaming-telemetry-platform

# Optional: your own credentials. Without .env, the dummy values in .env.example are used.
cp .env.example .env

make up                      # build the image, start SeaweedFS + pipeline, create the bucket
make pipeline PROFILE=tiny   # generate, ingest, gate, dbt build + tests, dbt docs, reconcile
```

The first `make up` builds the image (several minutes). `PROFILE=tiny` (50,500 landed events)
takes a few minutes; a fresh `PROFILE=dev` run (5,050,000 landed events) took 9–10 minutes on
the reference Mac (Docker Desktop with 7.75 GiB), and a rerun about 4.

All checkouts on one machine share the Compose project `telemetry`, and with it the lake and
metastore volumes. For a second, fully separate stack, set a project name on every command, for
example `COMPOSE_PROJECT_NAME=sandbox make up`. Only one stack fits in about 8 GB of memory, so stop
the other one first (`make down`).

The un-prefixed lake holds **one profile**: running `tiny` and then `dev` without a prefix is
refused (`LandingConflict`), because the landing already holds the other profile. To keep runs
apart, give each one a prefix (tables become `<prefix>_bronze`, … and files go under
`s3a://lake/_it/<prefix>/`):

```bash
make pipeline PROFILE=dev PREFIX=mydev
```

## Verify the results

`make pipeline` ends with reconcile; a passing run logs `reconcile passed: 14 checks` and exits 0.
Reconcile can be rerun on its own (add `PREFIX=...` for a prefixed run):

```bash
make reconcile
```

Expected values (each check also logs `expected` and `actual`):

| Check | tiny | dev |
|---|---|---|
| Bronze `player_events` (rows × (1 + dup)) | 50,500 | 5,050,000 |
| Bronze `purchases` | 3,500 | 350,000 |
| Quarantine `player_events` (seeded invalid rows) | 10 | 0 |
| Silver `player_events` (distinct + out-of-window copies − quarantined) | 49,992 | 5,000,005 |
| Old-schema events at or after the first drift event | 0 | 0 |
| Late fraction | 0.025 ± 0.005 | 0.025 ± 0.005 |
| Hot game share | 0.37 ± 0.02 | 0.37 ± 0.02 |
| Gold within-horizon + `late_after_close` = Silver | 49,992 | 5,000,005 |
| Gold `late_after_close` | 496 | 47,240 |

Rerunning `make pipeline` with the same profile and prefix is a no-op: the landing is skipped,
no file is ingested twice, and every count stays the same.

dbt lineage docs are generated into `dbt/target/`. To browse them, serve that folder, for example
`python3 -m http.server 8080 --directory dbt/target`, and open <http://localhost:8080>.

## Everyday commands

| Command | What it does |
|---|---|
| `make up` / `make down` | Start (build if needed) / stop the stack. Data stays in the named volumes. |
| `make pipeline PROFILE=tiny\|dev [PREFIX=name]` | The whole pipeline, in order, under a single-writer lock (ADR-0008). |
| `make reconcile [PREFIX=name]` | Only the reconcile checks. |
| `make shell` | A shell in the pipeline container (stages by hand: `python -m telemetry.cli ...`, `dbt ...`). |
| `make install` | Host dev setup: `uv sync` and the pre-commit hook. |
| `make check` | Lint, format check, mypy, unit tests (host; the CI `fast` job runs the same). |
| `make test-integration` / `make test-e2e` | Integration / end-to-end tests inside the container (need `make up`; run one at a time). |

Start, stop, reset and troubleshooting: [docs/runbooks/local.md](docs/runbooks/local.md).

## Continuous integration

Every pull request runs three jobs (`.github/workflows/ci.yml`). All three are required status
checks on `main`, with "require branches to be up to date" on (branch protection, checked
2026-12-15). They run in parallel, so a PR waits about 33 minutes, about 41 runner minutes in total.

- `fast`: `uv sync --frozen`, `uv lock --check`, `make check`.
- `integration`: builds the same Dockerfile on the amd64 runner, `make up`, the integration suite
  (including the ADR-0002 stack checks) and the tiny end-to-end pipeline with reconcile (~33 min).
- `dbt`: `make up` and `make pipeline PROFILE=tiny` (dbt build with all tests, reconcile; ~7 min).

## Known limitations

The full list, with what is verified and what is not, is in
[docs/agentic-log/m1-closeout.md](docs/agentic-log/m1-closeout.md#known-limitations). The main ones:

- **One writer at a time.** Delta on s3a and the embedded Derby metastore allow one Spark process;
  `make pipeline` enforces it with a lock, but stages run by hand do not take the lock.
- **A broken Spark-side s3a setting is not caught early** (finding F1): the storage preflight checks
  the bucket with pyarrow, not with Spark's config, so such a fault can hang a stage for minutes
  before a Java stack trace.
- **Memory is tight by design** (6 GiB pipeline, 1 GiB SeaweedFS); see the runbook if a container
  is OOM-killed.
- **An existing un-prefixed lake decides the profile.** If it holds `dev`, an un-prefixed
  `make pipeline PROFILE=tiny` is refused (`LandingConflict`); use `PREFIX=` (see above) or the
  matching profile.
- Local only: no orchestration (M2), no cloud (M5), the container runs as root (accepted for M1).

## Repository layout

| Path | Contents |
|---|---|
| `src/telemetry/` | Generator, ingestion, quality gate, reconcile, pipeline orchestrator, CLI |
| `dbt/` | Silver and Gold models, macros, singular tests |
| `config/` | Environment config, source contracts (YAML), profile manifests |
| `docker/`, `compose.yaml`, `Makefile` | Image, Spark config, local stack |
| `tests/` | `unit/` (host), `integration/` and `e2e/` (in the container) |
| `docs/` | Architecture, runbook, ADRs, agentic log, spec and plans, release notes |

## Working on this repository

Work happens on feature branches and lands through pull requests; CI must pass and the Lead
reviews and merges. Direct commits and pushes to `main` are not allowed. See
[CLAUDE.md](CLAUDE.md) for the agent's rules and autonomy boundaries.

## Links

- Spec and milestones: [docs/superpowers/specs/2026-11-28-platform-design.md](docs/superpowers/specs/2026-11-28-platform-design.md)
- Architecture: [docs/architecture/m1.md](docs/architecture/m1.md)
- Runbook: [docs/runbooks/local.md](docs/runbooks/local.md)
- ADRs: [docs/adr/](docs/adr/README.md)
- Agentic log and M1 closeout: [docs/agentic-log/](docs/agentic-log/README.md)
- Release notes: [docs/releases/v0.1.0.md](docs/releases/v0.1.0.md)
