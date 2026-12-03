# M1 Replicate Slice (v0.1.0) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans (inline, per `CLAUDE.md` "PR review").
> Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One command runs generate → Bronze → quarantine → Silver → Gold on SeaweedFS with Delta, and
`make reconcile` proves every layer against the manifest's ground truth (spec section 9, M1).

**Architecture:** Two Compose services (SeaweedFS, pipeline). The pipeline image bakes the ADR-0002 stack and one
`spark-defaults.conf`, shared by the PySpark stages and the dbt-spark session. PySpark owns landing → Bronze and the
contract-driven quality gate; dbt owns Silver and Gold. Stages run strictly in sequence (single Delta writer, single
Derby process), driven by `make`.

**Tech Stack:** Python 3.12/uv, pyspark 3.5.3, delta-spark 3.3.2, hadoop-aws 3.3.4, dbt-core 1.11.17 (ADR-0003) +
dbt-spark[session] 1.11.1, SeaweedFS 4.55, pydantic, pyyaml, numpy, pyarrow, Docker Compose, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-28-platform-design.md` (sections 5, 5a, 6, 9 M1).
**Stack:** `docs/adr/0002-stack-versions.md`.

## Global Constraints
- Versions exactly as ADR-0002, as amended by ADR-0003: pyspark==3.5.3 (not newer), delta-spark==3.3.2,
  dbt-core==1.11.17, dbt-spark==1.11.1,
  dbt-adapters==1.24.6, dbt-common==1.39.0, base image and SeaweedFS by digest, jar SHA-1s hard-coded in the Dockerfile.
- Dependencies: only the approved set. Adding them to `pyproject.toml` is a **[LEAD APPROVAL]** step (Task 2).
- Nothing downloaded at runtime: no `spark.jars.packages`; jars baked into the image.
- Environment differences only via `config/environments/*.yaml` + env vars; business logic never imports them.
- Stages strictly sequential; one Spark driver writes to the lake at a time.
- Docker ≤ 8 GB total; Spark driver ~4 GB at dev scale.
- Secrets: `.env` (gitignored), `.env.example` committed with local dummy credentials.
  The agent never reads or creates `.env`.
- Logging: stdlib `logging` with a JSON formatter; no logging dependency.
- mypy strict on `src/`; `make check` before every commit; TDD (failing test first).
- Lead checkpoints (s3a diagnosis, one Gold model + tests, kill-mid-write drill) are never done by the agent.
- Obsidian notes are updated at milestone closeout only, at the Lead's request.

## Delivery: PRs and review routing
One PR per task group, branched from up-to-date `main` after the previous PR merges. Each PR gets the full review
cycle (`CLAUDE.md` "PR review"): review package outside the repo, one `code-reviewer` per round, max 3 rounds,
reviewed SHA = PR head, required CI green on that SHA, nine-heading PR body. Each PR's own review rows go in the
next PR (`model-routing.md`, `interventions.md`); the last PR's rows go in the M1 closeout PR.

| PR | Tasks | Reviewer model | Why |
|---|---|---|---|
| 1 `fix/guard-dotenv` | 1 | **opus** | hooks + permissions |
| 2 `feat/pipeline-image` | 2 | **opus** | credentials, supply chain (jar checksums, image digests) |
| 3 `feat/contracts-environment` | 3 | sonnet | |
| 4 `feat/generator` | 4 | sonnet | |
| 5 `feat/bronze-quality` | 5 | sonnet | |
| 6 `feat/dbt-silver` | 6 | sonnet | |
| 7 `feat/dbt-gold` | 7 | sonnet | |
| 8 `feat/reconcile-pipeline` | 8 | sonnet | |
| 9 `ci/integration-dbt` | 9 | **opus** | CI |
| 10 `docs/m1-release` | 10 | sonnet | |

## Review Focus
1. Rerun after a successful run: every stage must be a no-op on row counts (no double-append to Bronze, no
   re-quarantine, no Silver/Gold drift). Tests in Tasks 5, 6, 7, 8.
2. Run killed between the Bronze commit and the quarantine write: rerun must finish quarantine without touching
   Bronze. Test in Task 5 (the Lead's live drill is checkpoint 3).
3. Late event whose copies straddle the 72h window and the 48h horizon: the window is anchored on the earliest
   ingestion of that identity, and the horizon uses each surviving row's own timestamps. Tests in Tasks 6 and 7.
4. Generator with the same seed run twice, or killed and rerun: identical landing files and manifest; a partial
   landing must not be ingested as complete. Test in Task 4.
5. SeaweedFS not ready, bucket missing, or wrong credentials: the stage fails fast with one clear error naming the
   endpoint and bucket, never a hang or a Java stack trace only. Test in Task 3 (unit) and Task 8 (integration).

---

### Task 1: Guard-hook dotenv false positives + PR #6 record carry-over (PR 1)

Diagnosis (2026-12-03, **verified**): both M0 false positives (`interventions.md` rows of 2026-11-29) were reproduced.
- Setup copy: `guard_bash.evaluate("cp .env.example .env", ...)` returns `None` (allowed), but a live `cp` of the
  example file was refused by **Claude Code's `Read(./.env.*)` / `Read(**/.env.*)` deny rules**
  (`"cp from '.../.env.example' was blocked by a deny rule"`), before the hook ran. A hook-only fix cannot solve it.
- Quoted text: `echo "path foo/.env.local is ignored"` is blocked by the hook. The quoted string is one shlex token;
  its last `/` segment, `.env.local is ignored`, starts with `.env.`.

**Files:**
- Modify: `.claude/hooks/guard_bash.py` (`_is_dotenv`), `tests/unit/hooks/test_guard_bash.py`
- Modify: `CLAUDE.md` (dotenv note)
- Modify: `docs/agentic-log/model-routing.md` (PR #6 rows), `docs/agentic-log/interventions.md` (fix rows)
- Add: this plan file

**Interfaces:**
- Produces: `_reads_dotenv(token: str, as_text: bool) -> bool`. A token containing `$(` or a backtick is scanned
  word by word (command substitution). A multi-word token is prose (`as_text`) only when the whole command just
  prints: every segment is `echo`/`printf` (no `printf -v`), with no substitution, subshell or process substitution
  (`_prose_allowed`). Every other token keeps the existing fail-closed path check, so `eval "cat infra/.env"` and
  `echo "cat infra/.env" | sh` stay blocked. Rulings 2026-12-03: the first draft exempted every multi-word token
  (would allow `eval`); PR #7 review rounds 1-2 showed that listing dangerous shapes leaks, hence the whole-command
  rule. A nested shell (`sh -c`) never gets the exemption (round 3).
  Deferred security limitations (Lead, 2026-12-03): the guard is defense in depth, not a shell security boundary.
  Accepted residual: printed text written to a file and run later. Out of scope, also allowed on `main`: a
  root-dir `.env` passed to `eval` or piped to `sh` (`eval "cat .env"`), and dotenv reads inside leading
  assignments (`x="$(cat .env)"`).
  The `ENV_FILE` fallback (D1) is created in Task 2, where Compose first uses it.

- [ ] **Step 1: Failing tests** in `test_evaluate` parametrization:
  allowed: `echo "path foo/.env.local is ignored"`, `printf '%s\n' "see docs/.env.local for details" >> notes.md`,
  `echo "a" && printf "copy to infra/.env.prod later"`;
  still blocked: `cat ".env"`, `cat 'foo/.env.local'`, `echo ".env"`, `echo "$(cat .env)"`,
  ``echo "x `cat infra/.env.local` y"``,
  `ls "$(cat .env)"`, `bash -c "cat .env"`, `eval "cat infra/.env"`, `echo "cat infra/.env" | sh`,
  `cat .env.example .env`, prose followed by `; cat .env`.
- [ ] **Step 2:** `uv run pytest tests/unit/hooks/test_guard_bash.py -v`: the 3 allowed cases FAIL, and so do the
  two quoted `$(cat .env)` cases (an existing gap, now covered); the rest pass.
- [ ] **Step 3:** Implement `_reads_dotenv` above. `_check_raw` (unparseable input) stays fail-closed, unchanged.
- [ ] **Step 4:** Tests pass; `make check` green.
- [ ] **Step 5: Setup copy without weakening the deny rules (D1).** Deny rules stay as they are. Extend the
  `CLAUDE.md` dotenv paragraph: the same rules also block copying `.env.example` (verified 2026-12-03), so the agent
  never creates `.env`; `cp .env.example .env` is a human setup step.
- [ ] **Step 6: Records.** Add PR #6 r1-r3 rows to the `model-routing.md` review table, copied from the PR #6 body:
  `2026-12-02 | #6 | 1 | opus | 52,588 | 21 | 99 s | With fixes | 0/0/8 | 0 | f7420bd`;
  `| 2 (scoped to fixes) | opus | 38,699 | 8 | 50 s | With fixes | 0/0/3 | 0 | 626cc92`;
  `| 3 (scoped to fixes, final) | opus | 24,956 | 6 | 25 s | Ready to merge | 0/0/0 | 0 | 4c6b016`.
  Add `interventions.md` "After M0" rows: the root cause of each false positive and the fix commit.
  Do not edit the M0 rows.
- [ ] **Step 7:** Commit, push, PR, Opus review (one reviewer per round).

### Task 2: Pipeline image, Compose and stack follow-ups (PR 2)

**Files:** Create `docker/pipeline.Dockerfile`, `docker/spark-defaults.conf`, `compose.yaml`, `.env.example`,
`tests/integration/test_stack_smoke.py`, `docs/adr/0003-pipeline-image.md`. Modify `pyproject.toml`, `uv.lock`,
`Makefile`, `docs/adr/README.md`.

**Interfaces:** Produces Make targets `up`, `down`, `shell`, `bucket`, `test-integration` (runs `pytest -m integration`
inside the pipeline container). `make test` stays unit-only (`-m "not integration and not e2e"`), so `make check`
and CI `fast` need no Docker.

- [ ] **Step 1 [LEAD APPROVAL, D5]:** Before adding anything, present to the Lead: the exact ADR-0002 pins; the
  proposed exact versions of pydantic, pyyaml, numpy, pyarrow and dev `types-PyYAML`; why each is compatible with
  pyspark 3.5.3 / Python 3.12 (including whether numpy 2 is acceptable); any constraints. Add them only after approval.
- [ ] **Step 2:** Failing `test_stack_smoke`: writes 1,000 rows to `s3a://lake/_smoke/<uuid>`, reads back 1,000,
  MERGEs to 1,500, history shows `WRITE`, `MERGE`; reads a Hive table from a second session after the first stops;
  `_metadata.row_index` is readable on a landed parquet file (needed for `_source_row`, D3; if it is not, stop and
  bring it to the Lead).
- [ ] **Step 2b (D5 compatibility):** failing `test_dbt_incremental_compat`: a throwaway dbt project under
  `tests/integration/` runs `dbt build` twice with `incremental_strategy='merge'` (unique_key, updates + inserts) and
  once with `insert_overwrite` + `partition_by` on Delta, asserting row counts and Delta history operations.
- [ ] **Step 3:** Dockerfile: digest-pinned base, uv binary copy, jar downloads verified against hard-coded SHA-1s
  (ADR-0002), `uv sync --frozen` (dev group included so pytest runs in the container; ADR-0003).
  `spark-defaults.conf`: Delta extensions/catalog, s3a path-style with
  `EnvironmentVariableCredentialsProvider`, Derby at `/metastore`, `spark.driver.memory=4g`.
  Compose: SeaweedFS by digest, healthcheck `curl -s -o /dev/null http://127.0.0.1:8333/`, named volumes, memory
  limits (pipeline 6g, SeaweedFS 1g). `make bucket` creates `lake` idempotently.
  D1 fallback: `Makefile` `ENV_FILE := $(if $(wildcard .env),.env,.env.example)`, passed as `--env-file $(ENV_FILE)`;
  a real `.env` always wins. `.env.example` holds only dummy values. Test: with a `.env` present, `make -n up` uses
  `.env` (checked in a `mktemp -d` copy by a human or in CI, since the agent never creates `.env`).
- [ ] **Step 4:** `make up && make test-integration` passes on arm64; record peak `docker stats`.
- [ ] **Step 5:** ADR-0003 records the ADR-0002 follow-ups: checksums now in code, hadoop-aws 3.3.4 matches
  pyspark 3.5.3's bundled Hadoop (verified by listing `pyspark/jars/hadoop-client-*` in the image),
  exact pins in `uv.lock`.
- [ ] **Step 6:** PR, Opus review. **Lead checkpoint 1** (broken s3a config) can run once this merges.

### Task 3: Environment seam, JSON logging, source contracts (PR 3)

**Files:** Create `src/telemetry/environment/{__init__,config,spark}.py`, `src/telemetry/logging.py`,
`src/telemetry/contracts/{__init__,models}.py`, `config/environments/local.yaml`,
`config/sources/{player_events,purchases}.yaml`, matching `tests/unit/` files.

**Interfaces:**
- `load_environment(name: str, env: Mapping[str, str]) -> Environment` (pydantic, frozen): `lake_uri`, `s3_endpoint`,
  `bucket`, `spark_conf: dict[str, str]`, `dbt_target`. Missing required env var → `ConfigError` naming the variable.
- `build_spark(envt: Environment, app_name: str) -> SparkSession` (the only module that imports environment specifics).
- `check_storage(envt: Environment) -> None`: raises `StorageUnavailable` naming endpoint and bucket (Review Focus 5).
- `load_contract(path: Path) -> SourceContract`: `name`, `columns: list[Column(name, type, nullable)]`,
  `identity_key: list[str]`, `ordering: list[str]`, `partition_column: "event_date"`, `row_rules: list[RowRule]`,
  `dedup_window_hours: int | None`. `configure_logging(level: str) -> None` emits one JSON object per line.

- [ ] Tests first: both YAML contracts load; schema columns match spec 5a exactly; unknown rule type, missing
  identity key, and a missing env var each raise with a precise message; log lines parse as JSON with `ts`, `level`,
  `stage`, `run_id`. Then implement; `make check`; PR.

### Task 4: Deterministic generator and manifests (PR 4)

**Files:** Create `src/telemetry/generator/{__init__,profiles,events,purchases,writer}.py`,
`config/manifests/{tiny,dev}.json` (profile inputs), `tests/unit/generator/`.

**Interfaces:**
- `load_profile(name: Literal["tiny", "dev"]) -> Profile`. dev = spec section 3 exactly: seed 42, 5,000,000 rows,
  7 days from 2026-01-01, 4 games, hot game 1 share 0.37, late 2.5% up to 72h, duplicates 1% (70% byte-identical,
  5 out-of-window), drift day 3 (`network_type`, PS5/PS4, 1.2.0 → 1.3.0), flush 5 min, 0 invalid rows.
  tiny: ~50,000 rows, same defect fractions, small out-of-window count, configured null-timestamp count (decision D4).
- `generate(profile: Profile, out: Writer) -> GroundTruth`. Generates per (day, producer) chunk with numpy
  (memory-bounded); writes parquet to `landing/<source>/event_date=…/` one file per (producer, flush), then writes
  `_manifest.json` (ground truth) **last**, as the completion marker.
- `GroundTruth`: `landed_rows`, `distinct_events`, `duplicate_copies`, `out_of_window`, `late_rows`,
  `invalid_rows`, `hot_game_share`, `first_drift_ts`, `purchases_rows`, per-`event_date` counts.

- [ ] Tests first (in-memory writer, small n): same seed → byte-identical output; dev profile constants as above;
  dup copies = 1% exactly, 70% byte-identical, out-of-window count exact; no event without `network_type` has
  `event_timestamp ≥ first_drift_ts`; every purchase `player_id` exists in player_events; `event_date` derived from
  event time; peak memory bounded by chunk size (assert chunk row cap). Then implement; PR.

### Task 5: Bronze ingest and quality gate (PR 5)

**Files:** Create `src/telemetry/ingestion/bronze.py`, `src/telemetry/quality/{rules,gate}.py`, `src/telemetry/cli.py`,
`tests/unit/quality/`, `tests/integration/test_bronze.py`, `docs/adr/0004-bronze-idempotency.md`.

**Interfaces:**
- `ingest(spark, contract, envt, run_id: str) -> IngestResult(files_new: int, rows_appended: int)`: refuses a
  landing without `_manifest.json`; reads only files whose path is absent from Bronze `_source_file`; one atomic
  Delta append adding lineage columns `_source_file`, `_source_row` (from `_metadata.row_index`), `_ingested_at`,
  `_run_id`. Bronze keeps every landed row; (`_source_file`, `_source_row`) is unique in Bronze.
- `apply_gate(spark, contract, run_id: str) -> GateResult(checked: int, rejected: int)`: evaluates row rules on Bronze
  rows not yet gated and MERGEs rejects into `quarantine.<source>` on (`_source_file`, `_source_row`), adding
  `_reject_rule`, `_rejected_at`, `_run_id` (D3: never matched on business keys).
- `python -m telemetry.cli {generate,ingest,gate,reconcile} --profile … --source …`.

- [ ] Tests first: unit `evaluate_rules` on pure rows (not_null on identity/timestamp/price). Integration on tiny:
  clean + rejects = total; (`_source_file`, `_source_row`) unique in Bronze and quarantine; two copies of one
  `event_id`, one with a null timestamp → only that copy is quarantined (D3); ingest twice → second appends 0;
  gate twice → quarantine count unchanged; simulated kill
  after the Bronze commit (gate not run) → rerun completes quarantine, Bronze unchanged (Review Focus 2); landing
  without manifest → refused. ADR-0004 records the mechanism and the kill-recovery argument. PR.

### Task 6: dbt project and Silver (PR 6)

**Files:** Create `dbt/dbt_project.yml`, `dbt/profiles/profiles.yml` (session method, env-var target),
`dbt/models/sources.yml`, `dbt/models/silver/{silver_player_events,silver_purchases}.sql` + `.yml`,
`dbt/tests/assert_dedup_winner.sql`, `dbt/macros/`, `tests/integration/test_dbt_silver.py`.

**Interfaces:** Silver = Bronze anti-joined to quarantine on (`_source_file`, `_source_row`), then deduplication
and the spec 5a transformations (D3). `silver_player_events` grain = (`event_id`, `dedup_group`): copies
within 72h of the identity's earliest ingestion form group 0, winner = `row_number()` over max
(`producer_id`, `source_sequence_number`); each copy beyond the window is its own group (survives, spec 5a).
Incremental `merge` on the grain, recomputing only identities present in new Bronze rows.
`silver_purchases`: one row per `purchase_id`, ordered on `purchase_timestamp`.

- [ ] Tests first (dbt singular + integration): `unique`/`not_null` on both grains; `relationships`
  purchases.player_id → player_events; `assert_dedup_winner` (no group has a non-max winner); tiny Silver =
  distinct + out-of-window − quarantined; a valid copy whose sibling copy was quarantined still reaches Silver (D3);
  second `dbt build` → counts unchanged; the window-boundary case from
  Review Focus 3. PR.

### Task 7: Gold models, except the Lead's (PR 7)

**Files:** `dbt/models/gold/*.sql` + `.yml` for `player_daily`, `revenue_daily`, `late_after_close`.
`game_health_daily` is **Lead checkpoint 2** (D2): the agent writes neither its SQL nor its tests.

**Interfaces:** horizon: accepted iff `ingestion_timestamp − event_timestamp ≤ 48h`, else `late_after_close`.
`incremental_strategy='insert_overwrite'` on `event_date`, rewriting only partitions present in new Silver rows.

- [ ] Tests first: grain `unique`/`not_null`; within-horizon + late_after_close = Silver; a late event rewrites only
  its own `event_date` partition (assert other partitions' Delta versions unchanged); rerun no-op. PR.

### Task 8: Reconcile and one-command pipeline (PR 8)

**Files:** Create `src/telemetry/reconcile/{__init__,checks}.py`, `tests/unit/reconcile/`,
`tests/e2e/test_pipeline_tiny.py`.
Modify `Makefile`.

**Interfaces:** `reconcile(spark, truth: GroundTruth) -> list[CheckResult(name, expected, actual, ok)]`; CLI exits
non-zero if any check fails and logs each check as JSON. Checks (spec section 9): Bronze = rows × (1 + dup)
(dev 5,050,000); Silver = distinct + out-of-window − quarantined (dev 5,000,005); zero old-schema events at or after
the first drift event; late fraction 2.5% ± 0.5%; hot game share 0.37 ± 0.02; Gold within + late_after_close =
Silver; quarantine = seeded invalid rows. `make pipeline PROFILE=…` runs generate → ingest → gate →
`dbt build` → `dbt docs generate` → reconcile, in sequence; `make reconcile` runs only the last.

- [ ] Tests first: unit checks with fabricated counts (pass, each failure, tolerance edges); e2e tiny pipeline green,
  then the whole pipeline rerun → reconcile still green and every layer count unchanged. Manual: dev profile run on
  the Mac with timing and peak memory recorded. PR.

### Task 9: CI integration and dbt jobs (PR 9)

**Files:** Modify `.github/workflows/ci.yml`.

- [ ] Add jobs `integration` (build the same Dockerfile on amd64, `make up`, integration tests, tiny e2e +
  reconcile) and `dbt` (`dbt build` + tests on tiny), using `.env.example` via `ENV_FILE`. Pin new actions by SHA;
  `permissions: contents: read`; timeouts. Re-runs the ADR-0002 checks on amd64 (known limitation). Opus review.
- [ ] **[LEAD]** After merge, the Lead makes `integration` and `dbt` required checks (GitHub settings).

### Task 10: Docs and release (PR 10)

**Files:** `README.md`, `docs/architecture/m1.md` (Mermaid diagram), `docs/runbooks/local.md`
(start/stop/reset/troubleshoot), ADRs `0005-derby-catalog`, `0006-pyspark-dbt-boundary`, `0007-single-writer`,
`docs/agentic-log/m1-closeout.md`, release notes draft, outstanding review rows.

- [ ] Clean-clone check in a `mktemp -d` clone following the README only (the human `cp` step is the Lead's), then
  `make up && make pipeline PROFILE=dev`. Known limitations listed.
  Closeout maps every spec section 9 criterion to evidence.
- [ ] **[LEAD]** Lead checkpoints 1-3 done; the Lead tags `v0.1.0` and publishes the release notes.

## Lead decisions (2026-12-03)
Plan approved in principle. PR 1 is authorized; each later PR starts only on the Lead's go-ahead. The ~5-day
estimate is provisional, not a deadline. No speculative optimizations, unnecessary abstractions or scope expansion;
the PR sequence and model routing above stay as agreed.
- **D1 Approved.** Keep the `.env*` Read deny rules. `.env.example` is the local fallback through `ENV_FILE`: it
  holds only dummy values, and a real `.env`, when present, always wins (the fallback never overrides it). The agent
  and CI never create or read `.env`.
- **D2 Approved.** The Lead implements `game_health_daily` in checkpoint 2; Task 7 builds the other three.
- **D3 Approved.** Bronze preserves every landed row; quarantine is idempotent. Silver excludes rejected records,
  then applies deduplication and the transformations in spec 5a. The rejection identity must never exclude a valid
  record: rejects are matched to Bronze on the per-row lineage key (`_source_file`, `_source_row`), the row's
  position in its landing file, never on business keys alone. Two copies of one `event_id` where only one is invalid
  therefore exclude only that copy (test in Task 5 and Task 6).
- **D4 Approved.** tiny: 7 days, 2 producers, 60-minute flush, 2 out-of-window copies, 10 null-timestamp rows. dev
  keeps 4 producers and 5-minute flushes (~8k landing files).
- **D5 Deferred to PR 2.** Before adding any dependency, present the exact versions, the compatibility rationale and
  any constraints for Lead approval. PR 2 also verifies dbt-spark 1.11.1 + Spark 3.5.3 + Delta 3.3.2 compatibility,
  specifically incremental `merge` (and `insert_overwrite` on Delta, used by Task 7), with a recorded test.
- **D6 Approved.** The Lead introduces the s3a fault independently in checkpoint 1; the agent prepares nothing for it.

## Risks
- Scope/time: ten PRs in ~5 days elapsed; review latency per PR dominates. Mitigation: PRs 3 and 4 do not depend on
  Docker and can be reviewed while PR 2 waits.
- amd64 CI build of a 5.3 GB image may exceed runner time or disk; fallback is a slimmer image, not a weaker check.
- numpy 2 / pyarrow with pyspark 3.5.3: we do not use the pandas API (assumed safe; Task 2 verified pyarrow
  parquet read by Spark, not numpy inside Spark).
- mypy strict: pyspark and delta ship types; only `pyarrow.*` needed `ignore_missing_imports` (PR 2, ADR-0003).
- dev scale (5M rows, ~8k small files) on a 4 GB driver is untested beyond the spike's 2 GB/1,500 rows.
- SeaweedFS STS startup error remains uninvestigated (ADR-0002); revisit only if it affects a stage.

## Out of scope
Airflow, skew handling, compaction, streaming, crashes, K8s, cloud, dashboards, the deferred M0 hook/CI minors other
than the two dotenv false positives, and workflow changes.
