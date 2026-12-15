# M1 closeout

Milestone: M1 Replicate slice → `v0.1.0` (spec section 9). Plan:
`docs/superpowers/plans/2026-12-03-m1-replicate-slice.md`. Work: PRs #7 to #19 (2026-12-02 to 2026-12-15).
State of `main` when Task 10 started: `865f173` (PR #18 merged by the Lead).

Labels used below: **verified** (run, with evidence), **Lead-reported**, **assumed** (not run),
**deferred** (decided not to do in M1), **untested** (known gap).

## Acceptance criteria (spec section 9)

| Criterion | Result | Evidence |
|---|---|---|
| Clean clone → `cp .env.example .env && make up && make pipeline PROFILE=dev` succeeds on the Mac, following the README only | Met, verified, with two stated deviations | [Clean-clone validation](#clean-clone-validation) below. Deviations: the `cp` step is the Lead's (decision D1: without `.env` the Makefile uses `.env.example`, the same values); the image build reused the local Docker layer cache (fully uncached builds from a clean checkout run in CI on every PR) |
| `make reconcile` passes for dev: Bronze 5,050,000; Silver 5,000,005; zero old-schema events after the first drift event; late fraction in tolerance; Gold within-horizon + `late_after_close` = Silver; quarantine matches seeds | Met, verified | 14/14 checks on fresh dev runs: prefix `devfresh_20261213b` (PR #15, ADR-0008 Verification) and the clean clone below; also 14/14 on the canonical un-prefixed dev lake (2026-12-15, read-only, see [Canonical dev lake](#canonical-dev-lake)) |
| Rerun of every stage is a no-op on row counts | Met, verified | Full dev rerun: landing skipped, 0 files ingested, 0 rejected, identical check values (ADR-0008; clean clone below) |
| A run killed mid-write recovers on rerun | Met, verified for the tested cases | Checkpoint 3: kill during the first Bronze write, during `dbt build`, and between stages (`m1-checkpoints.md`). Untested cases: see [Untested](#untested) |
| `dbt build` green with tests (unique/not_null on grains, relationships, custom dedup test); `dbt docs` lineage generated | Met, verified | PASS=43 (CI `dbt` job, every PR); `relationships` from `silver_purchases.player_id` to `silver_player_events`; `assert_dedup_winner`; `dbt docs generate` runs in `make pipeline` (`dbt/target/index.html`, `catalog.json`) |
| CI required checks green on `main` | Met, verified | `fast`, `integration` and `dbt` are required status checks on `main` (classic branch protection, strict, no rulesets; GitHub API, 2026-12-15, set by the Lead) and green on `main` after PR #18 (run 49505938747) and on this PR's head. An earlier read the same day still listed only `fast` |
| Tag `v0.1.0` + release notes | Notes ready; tag and release pending (Lead) | [docs/releases/v0.1.0.md](../releases/v0.1.0.md); the Lead tags and publishes after merge |
| README, architecture diagram, ADRs (spike versions, catalog, PySpark/dbt boundary, Bronze idempotency, single-writer), runbook (start/stop/reset/troubleshoot), known limitations | Met | `README.md`; `docs/architecture/m1.md` (Mermaid); ADR-0002 (versions and the Derby catalog), ADR-0009 (boundary, Accepted by the Lead 2026-12-15), ADR-0004 (Bronze idempotency), ADR-0008 (single writer); `docs/runbooks/local.md`; Known limitations below |
| Lead checkpoints (1) broken s3a config, (2) one Gold model + tests, (3) kill mid-write | Met | (2) Lead-written, PR #14 (`game_health_daily`). (1) and (3) Claude-executed and Lead-reviewed, accepted by the Lead on 2026-12-14 as a recorded M1-only exception (`CLAUDE.md`, `m1-checkpoints.md`) |
| Agentic log populated for M0–M1 | Met, one gap | `interventions.md`, `model-routing.md` (every review round through PR #19 round 3), `time.md`. Gap: Lead active minutes for M1 are not recorded; left pending because no reliable measurement exists |

The plan named separate ADRs `derby-catalog`, `pyspark-dbt-boundary` and `single-writer`. The catalog
decision was already recorded in ADR-0002 (embedded Derby with Hive support, its single-process
limit and its verification), so no duplicate ADR was written; the boundary is ADR-0009 and the single
writer is ADR-0008.

## Clean-clone validation

Run on 2026-12-15 by the agent on the Lead's Mac (arm64, Docker Desktop with 7.75 GiB; the
`airflow-lab` stack was also running), following the README only. Script and full log are archived outside the
repo in `~/Archives/agentic-gaming-telemetry-platform/m1-clean-clone-2026-12-15`.

| Step | Command | Result |
|---|---|---|
| Clone | `git clone --branch docs/m1-release` into a new `mktemp -d` directory | `5991ce1`; no `.env`, no `.venv` |
| Isolation | `COMPOSE_PROJECT_NAME=m1clean` on every command (README note) | new volumes `m1clean_seaweed`, `m1clean_metastore`; canonical `telemetry_*` volumes unchanged (same creation time before and after, stack stopped during the run) |
| Credentials | no `cp .env.example .env` (decision D1, the Lead's step) | Makefile used `--env-file .env.example` |
| Start | `make up` | rc 0, 12 s (image from the local layer cache) |
| Fresh dev run | `make pipeline PROFILE=dev` | rc 0, 615 s: generate 184 s, ingest 124 + 28 s (30,968 + 2,016 files), gate 24 + 19 s (0 rejected), `dbt build` 175 s (PASS=43), docs 13 s, reconcile 46 s **14/14** |
| Reconcile alone | `make reconcile` | rc 0, 39 s, 14/14 |
| Rerun | `make pipeline PROFILE=dev` | rc 0, 232 s: landing skipped, 0 new files, 0 rejected, PASS=43, 14/14 with identical values |
| Docs | `dbt/target/` | `index.html`, `catalog.json`, `manifest.json` present |
| Stop | `make down` | rc 0 |

Reconcile values (all three runs): Bronze `player_events` 5,050,000, `purchases` 350,000;
quarantine 0; Silver `player_events` 5,000,005; late fraction 0.025; Gold within-horizon +
`late_after_close` = 5,000,005; `late_after_close` 47,240.

Limits of this evidence: the image came from the local Docker layer cache, because host disk was at
97% and an uncached 5.6 GB rebuild risked filling it. Uncached builds from a clean checkout are
covered by the CI `integration` and `dbt` jobs on every PR (amd64, tiny profile). The validation
volumes `m1clean_seaweed` and `m1clean_metastore` were deleted on 2026-12-15 with the Lead's
approval, after checking their Compose project label (`m1clean`), their creation time (the run's
start) and that no container used them; no other volume was touched.

## Canonical dev lake

The Lead's canonical un-prefixed dev lake was generated before PR #13, so its first
`_manifest.json` had no `late_after_close` and the landing guard and reconcile refused it (Task 8,
2026-12-12). On 2026-12-13, with the Lead's approval, only the manifest was upgraded: all data files
are byte-identical to a fresh landing of the current generator, the old manifest is backed up in
`~/Archives/agentic-gaming-telemetry-platform/canonical-manifest-v1-2026-12-13/`, and reconcile
passed 14/14 (`interventions.md`, 2026-12-13). A first draft of this closeout and of the Task 10
report repeated the 2026-12-12 state by mistake (`interventions.md`, 2026-12-15).

Checked again on 2026-12-15, read-only (no generate, ingest, gate or dbt run):

| Check | Result |
|---|---|
| `_manifest.json` read and validated with the generator's own model and identity check | valid, 777 bytes, `late_after_close` 47,240; identity matches the `dev` profile, differs from `tiny` |
| `make reconcile` (no prefix) | rc 0, 14/14 in 81 s |

So, on that lake, an un-prefixed `make pipeline PROFILE=dev` skips landing (the guard finds a
complete `dev` manifest), and an un-prefixed `PROFILE=tiny` is refused with `LandingConflict`
("landing holds ... reset the lake or use another --prefix"). The canonical data and
`devfresh_20261213` were not modified.

## Implemented and verified

- Synthetic generator with `tiny` and `dev` profiles and a ground-truth manifest (PR #10).
- YAML source contracts and an environment seam (PR #9); Bronze ingestion with per-file
  idempotency and lineage, quality gate with quarantine (PR #11, ADR-0004, ADR-0007).
- Silver dedup in dbt (PR #12, ADR-0005); Gold with the 48 h horizon and `late_after_close`
  (PR #13, #14, ADR-0006).
- Reconcile (14 checks) and the `make pipeline` orchestrator with the single-writer lock
  (PR #15, ADR-0008).
- Pipeline image (PR #8, ADR-0003): verified on arm64 (Mac) and amd64 (CI, PR #18).
- CI: `fast`, `integration`, `dbt` on every PR, actions pinned by SHA, read-only token, no
  persisted credentials (PR #18, this PR).
- Docs: README, runbook, architecture, ADR-0009, release notes (this PR).

## Known limitations

- **F1, Spark-side s3a faults are not caught early** (Lead decision 2026-12-14, known limitation of
  `v0.1.0`). The storage preflight uses pyarrow, so a wrong Spark s3a setting passes it; checkpoint 1
  measured a hang of about 13 minutes before a Java error. Retry tuning and a Spark-side preflight
  are deferred.
- **Single writer.** One Spark process at a time (Delta on s3a without a coordinating log store,
  embedded Derby). `make pipeline` enforces it; stages run by hand and tests do not take the lock.
- **Memory is tight.** Pipeline 6 GiB, SeaweedFS 1 GiB with `GOMEMLIMIT=700MiB`. Before that soft
  limit, a fresh dev `dbt build` got SeaweedFS OOM-killed; with it, two fresh dev runs (PR #15 and
  the clean clone) and their reruns passed. Not a guarantee.
- **Gold partition gaps** (ADR-0006): a partition that becomes empty, or an event whose `event_date`
  moves, is not repaired by a normal rerun. `assert_horizon_split` detected both on a handcrafted set;
  detection at dev scale and for every input is not claimed. Repair: Gold full refresh (runbook).
- **One profile per un-prefixed lake.** The landing guard refuses a profile that differs from the
  one the lake holds (`LandingConflict`); on the Lead's machine the canonical lake holds `dev`, so an
  un-prefixed `tiny` run is refused there. Use a prefix. A lake generated before PR #13 is refused
  too (its manifest has no `late_after_close`); none is known to remain ([Canonical dev lake](#canonical-dev-lake)).
- **Root container with the repo bind-mounted** (ADR-0003): accepted by the Lead for the current
  local and CI environments; non-root hardening deferred until after M1.
- **CI cost:** about 41 runner minutes per PR (`integration` ~33, `dbt` ~7, `fast` ~1; two uncached
  image builds) and about 33 minutes of waiting, since the jobs run in parallel; docs-only PRs included. Caching and runtime optimization deferred (Lead, 2026-12-15).
- **dbt-spark session mode** and embedded Derby are dev and CI conveniences, not a production model.
- **SeaweedFS STS start-up error** (ADR-0002) is logged and uninvestigated; no effect observed.
- **pyspark 3.5.3 is an sdist**: its build dependencies are not pinned by `uv.lock` (ADR-0003).

## Untested

- Kill during an append to an existing Bronze table, during the gate MERGE, and the window of a
  first ingest before the table is registered (argued safe in ADR-0004, not run).
- Gold partition-gap detection at dev scale (ADR-0006).
- Recovery after an OOM kill (of the pipeline or SeaweedFS container): expected from stage
  idempotency after `make up`, not run; the OOM-killed prefix `devfresh_20261213` was kept, not resumed.
- Repeated fresh dev runs under memory pressure: two fresh runs and their reruns passed with
  `GOMEMLIMIT`, which is evidence, not a guarantee.
- Delta 3.3.x with Spark 3.5.4 and 3.5.5 (ADR-0002).
- Any host other than the Lead's Mac (arm64, Docker Desktop with 7.75 GiB) and GitHub's
  `ubuntu-latest` amd64 runners.

## Deferred (decided, not forgotten)

| Item | Source | Target |
|---|---|---|
| Spark-side s3a preflight, retry tuning (F1) | Lead, 2026-12-14 | After M1 |
| Non-root container | ADR-0003, Lead 2026-12-15 | After M1 |
| CI image caching, runtime optimization | Lead, 2026-12-15 | After M1 |
| `init: true` for the pipeline service (PID 1 signal handling) | PR #15 review | After M1 |
| ADR-0008 title wording (kept per ADR-0001) | PR #15 r3 minor 1 | Not planned |
| M0 hook minors: `git commit -n`, `push --all/--mirror`, `env`/`nohup` wrappers, `gh api graphql` merge mutation; post-edit hook timeout and `MultiEdit`; deny-rule variants (`-f`, `rm -fr`, `--volumes`); Python 3.11 parse check for hooks | M0 closeout | Out of M1 scope (plan); revisit before hooks are relied on more |

Closed from the M0 debt list in M1: both guard dotenv false positives (PR #7); jar SHA-1 checks,
Hadoop match and exact pins (ADR-0003, PR #8); `types-PyYAML` with `pyyaml`; CI
`persist-credentials: false` on every checkout (PR #18 and this PR).

## Effort

- 30 M1 review rounds (PR #7 to #18 and the checkpoint 2 pre-PR review), 2,110 s of reviewer time
  (`model-routing.md`). This PR adds rounds 1 to 3 (280 s, opus); the round that reviews this
  closeout update is recorded in the PR #19 body and lands with the next log change (CLAUDE.md). Orchestrator time and Lead active minutes for M1 are not recorded.
- 42 interventions logged since 2026-12-01 (`interventions.md`).
- The workflow change effective 2026-12-02 (inline implementation, one reviewer per round) has M1
  data now; whether it saved tokens or cost compared with M0 is not analysed here (M2 comparison
  report).
