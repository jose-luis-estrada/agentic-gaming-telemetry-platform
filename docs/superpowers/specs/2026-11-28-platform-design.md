# Agentic Gaming Telemetry Platform — Design

Date: 2026-11-28 · Status: approved by Engineering Lead · Committed to the repo as
`docs/superpowers/specs/2026-11-28-platform-design.md` (first act of M0), then superpowers:writing-plans
produces the M0+M1 implementation plan.

## 1. Intent and why
Rebuild the gaming-telemetry lakehouse (github.com/jose-luis-estrada/gaming-telemetry-platform) from
scratch with a supervised AI-agent workflow. The deliverable is equally the platform and the
*workflow evidence*: can a supervised agent produce a better engineering solution than the Lead's
original, and how do we know? Secondary: defensible hands-on skill in Spark, Delta, dbt, Airflow,
Docker, Kubernetes, Terraform, AWS, Databricks for a DE job search. The project must yield portfolio
value within ~1 week and must not crowd out job applications.

Phasing: **Replicate → Improve → Extend.** The old repo is a correctness/evaluation baseline (its
specs, reference numbers, ADR reasoning), never code to copy.

## 2. Goals / non-goals / anti-goals
Goals
- G1 Presentable local MVP (`v0.1.0`) in ~1 week elapsed: one command runs generate → Bronze →
  quarantine → Silver → Gold on S3-compatible storage with Delta, reconciled against ground truth.
- G2 Professional workflow: feature branches, PRs, CI required checks, AI + human review, ADRs.
- G3 Measurable evidence log: interventions, defects caught (and by which gate), time split.
- G4 Later milestones each independently demonstrable (Airflow, comparison, extend, K8s, cloud).

Non-goals (M1): Airflow, skew salting, compaction, streaming, crash screenshots/binary data,
Kubernetes, any cloud resource, full 50M scale, dashboards/BI.

Anti-goals (failure even if it "works")
- Lead cannot explain/defend a component. Quality gates weakened to get green. Code copied from the
  old repo. MVP scope creep pushing v0.1.0 past ~1 week. Any cloud cost or external change without
  approval. Unreproducible setup ("works on my machine").

## 3. Constraints (verified)
- Apple M1 Pro, 10 cores, 16 GB RAM, ~56 GB free disk; Docker Desktop (daemon was off at check).
  Budget: Docker ≤ 8 GB; Spark driver ~4 GB.
- Local-first, no paid services. Cloud only in M5 with explicit approval per action.
- Old dev profile spec (benchmark): seed 42, 5,000,000 rows, 7 days from 2026-01-01, 4 games
  (hot game 1 at 0.37±0.02), late 2.5%±0.5% up to 72h, duplicates 1% (70% byte-identical,
  5 out-of-window, 72h dedup window), schema drift day 3 (`network_type` in metadata, PS5/PS4,
  1.2.0→1.3.0), small files flush 5 min, crashes 0.5% (deferred).

## 4. Approaches considered (decided in conversation)
| Decision | Options | Chosen | Why |
|---|---|---|---|
| Relationship to old repo | same domain/new stack · new challenges · fresh problem | Replicate→Improve→Extend (1 then 2) | Old results = objective oracle for judging agent output; new challenges after a baseline |
| M1 stack | dbt in/Airflow later · Airflow in/dbt later · both, thinner | dbt in, Airflow M2 | dbt is core learning; Airflow+Spark in Compose is the top week-1 overrun risk on 16 GB |
| Benchmark | same spec dev scale · full 50M · new spec qualitative | same spec, dev scale | number-for-number comparison, fits memory |
| Repo visibility | public · private until v0.1.0 | public from day 1 | free branch protection; honest in-progress story |
| Agent autonomy | branch/PR freely, ask for deps · ask every push · deps free | branch/PR freely, ask for deps | low supervision cost, supply-chain control |
| Merge gate | checks required + Lead merges · bot account + 1 approval | checks required, Lead merges | no extra credentials; self-approval impossible under one account |

## 4a. Next steps after approval
1. M0, step 1: `git init`, create the public GitHub repo (approved here), commit this design to
   `docs/superpowers/specs/2026-11-28-platform-design.md`.
2. Invoke superpowers:writing-plans to produce the M0 + M1 implementation plan
   (`docs/superpowers/plans/`) for Lead approval before any implementation code.
3. Then the half-day version-pinning spike (throwaway), and its ADR.

## 5. Architecture (M1)
```
host: make <target>  ──►  docker compose
   ├─ seaweedfs   (weed server -s3; S3 API, path-style; named volume)  ← storage
   └─ pipeline    (Java 17 + Python 3.12 + uv; Spark local[*] + Delta; dbt-spark session)
        generate ──► s3a://lake/landing/<source>/event_date=…/ (parquet, immutable)
        ingest (PySpark, YAML contracts, lineage cols) ──► bronze.<source> (Delta)
        quality gate (row rules) ──► quarantine.<source> (Delta, rule/run/time)
        dbt build: silver (bounded dedup, incremental merge) ──► gold (daily aggregates,
                   48h horizon, late_after_close) + dbt tests + dbt docs
        reconcile ──► compares every layer to manifest ground truth; non-zero exit on mismatch
```
Sources: `player_events` and `purchases` (proves "new source = one YAML, zero framework code").
Gold: `player_daily`, `game_health_daily`, `revenue_daily`, `late_after_close`.
Layer guarantees replicate the old repo's table (immutable landing, lineage in Bronze, nothing
dropped silently, Silver one row per business key ordered by producer sequence, Gold late data
within 48h corrects only affected partitions; any stage rerun is a no-op on row counts).

PySpark vs dbt boundary: PySpark owns landing→Bronze and the contract-driven quality gate
(programmatic, config-driven, file-level idempotency). dbt owns Silver and Gold (set-based SQL,
tests, lineage, docs) — directly portable to dbt-databricks in M5.

Environment seam: all environment differences (storage URI scheme/endpoint, Spark conf, credentials,
dbt target) come from config + env vars; business logic never imports environment specifics.

## 5a. Baseline semantics (re-derived from old repo specs: ADR-0003/0006/0007/0008, sources/*.yaml)
Specs are re-implemented, not copied. "Match" means counts, fractions and invariants, not identical
rows: a new generator with the same seed will not reproduce the same rows.
- **Partitioning:** landing and every layer partitioned by a canonical `event_date` set by the
  generator from event time, never re-derived downstream. Late events land in already-closed
  partitions. Files are one per (producer, 5-minute ingestion flush).
- **player_events:** event_id, player_id, game_id, event_type, event_timestamp,
  ingestion_timestamp, producer_id, source_sequence_number, metadata (JSON string), stack_trace.
  identity_key `event_id`; winner = max `(producer_id, source_sequence_number)`; `row_number` (not
  rank); 72h window between copies of one identity, anchored on the earliest ingestion; copies
  beyond the window survive (+5).
- **purchases:** purchase_id, player_id, item_id, item_category, currency, price_usd,
  purchase_timestamp; single producer; ordering on purchase_timestamp; no seeded defects; volume
  scaled to the window (~50k/day); joins to player_events via player_id (relationship test).
- **Late horizon:** Gold accepts an event if `ingestion_timestamp − event_timestamp ≤ 48h`;
  otherwise it goes to `late_after_close`. Rewrites only affect `event_date` partitions. Invariant:
  within + past horizon = Silver.
- **Schema drift (hard rule):** a global clean cutover in event time. No event without
  `network_type` may have `event_timestamp ≥` the minimum event_timestamp of any drift-key event.
- **Quality rules:** row rules are not_null on identity/timestamp/price, and failures go to
  quarantine with `_reject_rule`, `_rejected_at`, `_run_id` plus lineage (clean + rejects = total).
  *Clarification (Lead, 2026-12-07):* for player_events, "timestamp" covers both `event_timestamp`
  and `ingestion_timestamp`, because the ingestion time anchors the 72h dedup window and the 48h
  late horizon. As for every rule, a failing row stays in Bronze and is quarantined (decision D3).
  Aggregate rules: hard ones fail the run, soft ones report within a tolerance (hot game share,
  late rate). *My call:* the `dev` benchmark profile seeds 0 invalid rows (parity with the old
  repo). The `tiny` profile seeds a small configured count of null-timestamp rows so quarantine is
  exercised, and reconcile then expects Silver = distinct + out-of-window − quarantined.
- **Comparison (M2):** layer row counts, defect fractions, Gold row counts and Gold invariants
  against the old repo's dev profile run read-only, plus runtime and peak memory.

## 6. Decided "how" (my calls, Lead may override while reviewing)
- **Spark config and jars:** jars (delta, hadoop-aws, aws-sdk-bundle) are baked into the image and
  config lives in `spark-defaults.conf`, so the ingest process and the dbt-spark session process get
  identical sessions. Nothing is downloaded at runtime (`spark.jars.packages` is not used). The spike
  must prove dbt-spark session mode picks this up.
- **Version-pinning spike first (half day, throwaway):** prove Spark + Delta + hadoop-aws + SeaweedFS
  + dbt-spark session on arm64. Default candidate Spark 3.5.x / Delta 3.3.x / hadoop-aws 3.3.4
  (best-known dbt-spark compatibility); try Spark 4.0/Delta 4.0 only if spike shows dbt-spark works.
  Result recorded in an ADR.
- Spark local mode in one container (cluster mode belongs to M4 Kubernetes).
- **Table catalog:** embedded Derby Hive metastore persisted on a volume, shared sequentially by
  ingest and dbt processes (single process at a time). Postgres-backed metastore revisited in M2
  when Airflow brings Postgres. Recorded as ADR.
- **Delta single-writer limitation:** on s3a, OSS Delta's default S3SingleDriverLogStore is safe
  only for writes from one Spark driver (JVM) at a time, across the whole lake and not per table.
  Ingest and dbt are separate JVMs, so stages must run strictly in sequence. `make` enforces this
  locally, and Airflow will enforce it in M2 (max one active run plus a pool). Whether SeaweedFS or
  AWS S3 conditional writes (available since 2024) can lift this in OSS Delta is an M5 question.
- Data profiles: `tiny` (CI, ~50k rows, all three M1 defects countable) and `dev` (old dev spec).
- M1 seeded defects: duplicates, late arrivals, schema drift (silent correctness bugs). Generator
  still produces skew distribution (it's just a game_id distribution) but skew *handling* is M2.
- Secrets: `.env` (gitignored) + committed `.env.example` with local dummy credentials.
- Logging: stdlib `logging` with JSON formatter (no extra dependency).
- Everything runs in the pipeline container via `make`. CI builds the **same Dockerfile** for amd64
  (GitHub runners). The Mac builds arm64. An arm64-vs-amd64 difference is a documented risk; a
  multi-arch push to a registry is deferred.
- **Approved dependency set (adding anything else requires Lead approval):** pyspark, delta-spark,
  dbt-core, dbt-spark[session], pydantic, pyyaml, numpy, pyarrow; dev: ruff, mypy, pytest,
  pre-commit, types-PyYAML. Exact pins from the spike.

## 7. Engineering workflow and guardrails
- Superpowers flow per milestone: spec → writing-plans → subagent-driven-development with TDD →
  requesting-code-review (agent reviewer) → PR → Lead review → Lead merges. This was the M0 flow.
  From 2026-12-02 the agent executes plans inline and one read-only reviewer reviews each PR round
  (`CLAUDE.md`, "PR review").
- Agent may without asking: create branches, commit, push feature branches, open PRs, run local
  Docker. Must ask: new dependencies, GitHub settings, destructive data/volume ops, anything
  external or paid. Never: merge, push/commit to main, `--no-verify`, read `.env*`.
- `.claude/settings.json`: permissions deny `gh pr merge`, `Read(.env*)`, `git push * main`; ask on
  `docker compose down -v`, `rm -rf`. Hooks: PostToolUse(Edit|Write) → ruff format + ruff check +
  mypy on changed Python file; PreToolUse(Bash) → block `--no-verify`, any commit while on main,
  and any push whose refspec or upstream resolves to main. These are a convenience layer only:
  pattern rules are bypassable (e.g. `HEAD:main`), so **server-side branch protection is the real
  guard for pushes and commits to `main`**, documented as such. It is not a backstop for merges (the agent uses the
  Lead's gh credentials and protection requires 0 approvals); the "never merge" boundary rests on the hook, the deny
  rule and instructions.
- Quality tools: ruff (lint+format), mypy strict on `src/`, pytest tiers (unit / integration with
  Compose / e2e on `tiny`), dbt tests, pre-commit.
- CI (GitHub Actions): `fast` (lint, types, unit), `integration` (Compose + tiny e2e + reconcile),
  `dbt` (build + test). Branch protection on `main`: PR required, 0 approvals. Required checks: `fast` in M0; `integration` and `dbt` become required in M1, once they contain real work (placeholder jobs would be a green check that verifies nothing). The agent
  works under the Lead's gh credentials, and GitHub forbids self-approval. The human gate is the
  Lead's review and merge, and the agent is denied `gh pr merge` (decided by the Lead).
- PR template: summary, linked issue, review depth (deep/skim) with reason, verification evidence,
  new deps (should be none), agentic-log entry. This was the M0 template; from 2026-12-02 it is the
  Lead's nine-heading executive summary (`.github/PULL_REQUEST_TEMPLATE.md`).
- Evidence: `docs/adr/`; `docs/agentic-log/interventions.md` (date, agent action, issue, caught by:
  hook/CI/test/AI review/Lead, fix); `docs/agentic-log/time.md` (Lead active minutes per session;
  agent execution time from sessions; elapsed from git/PR timestamps).

## 8. Repository layout
```
CLAUDE.md  README.md  Makefile  compose.yaml  pyproject.toml  uv.lock  .env.example
.claude/{settings.json,hooks/}   .github/{workflows/,PULL_REQUEST_TEMPLATE.md,ISSUE_TEMPLATE/}
docker/pipeline.Dockerfile
config/{manifests/{tiny,dev}.json, sources/*.yaml, environments/local.yaml}
src/telemetry/{generator/,contracts/,ingestion/,quality/,environment/,reconcile/,cli.py}
dbt/{dbt_project.yml,profiles/,models/{silver,gold},tests/,macros/}
tests/{unit,integration,e2e}/
docs/{adr/,architecture/,runbooks/,agentic-log/,superpowers/{specs,plans}/}
```

## 9. Milestones and acceptance criteria
Times: **H** = Lead active time, **A** = agent execution, **E** = elapsed.

**M0 Foundations (E ~1 day; H ~2 h; A ~2–3 h)** — git repo + public GitHub repo (with approval),
CLAUDE.md, settings/hooks, pyproject + tooling, CI skeleton, PR/issue templates, branch protection,
ADR-0001 (adopt ADRs) + log files, spec committed. *Done when:* a trivial PR passes all required
checks, the hook demonstrably blocks a commit on main, and Lead merges it.

**M1 Replicate slice → `v0.1.0` (E ~5 days; H ~8–12 h incl. checkpoints; A ~15–25 h)**
*Done when:*
- Clean clone → `cp .env.example .env && make up && make pipeline PROFILE=dev` succeeds on the
  Mac, following README only.
- `make reconcile` passes for dev profile: Bronze = rows×(1+dup) = 5,050,000; Silver = distinct +
  out-of-window dups (5,000,005); zero old-schema events after first drift event; late fraction
  within tolerance; Gold within-horizon + late_after_close = Silver; quarantine counts match seeds.
- Rerun of every stage is a no-op on row counts; a run killed mid-write recovers on rerun.
- `dbt build` green with tests (unique/not_null on grains, relationships, custom dedup test);
  `dbt docs` lineage generated.
- CI required checks green on `main`; tag `v0.1.0` + release notes.
- README, architecture diagram, ADRs (spike versions, catalog, PySpark/dbt boundary, Bronze
  idempotency, single-writer), runbook (start/stop/reset/troubleshoot), known limitations.
- Lead checkpoints done (~3 h): (1) diagnose deliberately broken s3a config; (2) author one Gold
  dbt model + tests; (3) kill a run mid-write and prove rerun safety. Agent does not do these.
- Agentic log populated for M0–M1.

**M2 Orchestrate + Improve (`v0.2.0`, E ~1 week)** — Airflow (Compose, Postgres metastore), DAG with
retries/backfill by date; skew observed + mitigated; small files + compaction; comparison report
vs old repo on dev profile (correctness, runtime, peak memory, LOC/complexity, test coverage of
requirements, clean-clone setup time). Lead checkpoint: break a task, diagnose in Airflow UI.

**M3 Extend (pick one at the time):** dbt dimensional model (sessions/retention, SCD) · orchestrated
backfills · streaming ingestion (Structured Streaming + checkpoints).

**M4 Kubernetes exercise:** kind cluster; pipeline stages as K8s Jobs; ConfigMaps/Secrets, PVCs,
requests/limits, probes; failure drill (OOMKilled pod). Optional Airflow KubernetesPodOperator.
Evaluate EKS on paper only.

**M5 Cloud:** Terraform (S3, IAM least privilege, budget alarm) + Databricks (dbt-databricks target,
same models); local still works; documented local↔cloud differences; tested `terraform destroy`.
Every apply requires explicit approval.

## 10. Left to the builder
Internal module design, generator algorithm (must be deterministic, memory-bounded, reproducible by
seed), Bronze idempotency mechanism (e.g. Delta txnAppId/txnVersion or ingest log) as long as
rerun/kill-recovery criteria hold, exact dbt incremental strategy, test fixtures, Makefile targets
beyond those named.

## 11. Risks
Version compatibility (mitigated by spike) · memory pressure (budgets, tiny/dev profiles) · Derby
metastore single-process lock (sequential stages) · Lead review bandwidth (review-depth labels) ·
dbt-spark session mode is dev-only (documented; replaced in M2/M5).

## 12. Verification of this design
Spike proves the stack; M0 proves guardrails (blocked commit, failing check blocks merge); M1 proven
by `make reconcile`, rerun/kill drills, CI, and a clean-clone run.
