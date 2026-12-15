# CLAUDE.md

Project instructions for the coding agent. Spec: `docs/superpowers/specs/2026-11-28-platform-design.md`.

## Roles
- **Lead** (human): reviews and merges PRs, owns GitHub settings, approves new dependencies, does the Lead checkpoints below.
- **Agent** (you): plans, implements and fixes directly on feature branches (spec, plan, inline execution with TDD,
  one independent review per round, PR). The Lead reviews and merges.

## Autonomy boundaries (spec section 7)
- **May do without asking:** create branches, commit, push feature branches, open PRs, run local Docker.
- **Must ask first:** new dependencies, GitHub settings, destructive data or volume operations, anything external or paid.
- **Never:** merge, push or commit to `main`, skip hooks with `--no-verify`, read `.env*` files (`.env.example` is fine).

Hooks (`.claude/hooks/`) and `.claude/settings.json` deny/ask rules are a convenience layer. Pattern rules are
bypassable, so server-side branch protection on `main` is the real guard for pushes and commits. It is not a
backstop for merges: the agent uses the Lead's gh credentials and protection requires 0 approvals, so the
"never merge" boundary rests on the guard hook, the deny rule and these instructions. The guard hook is live in agent
sessions: heredoc and quoted text are tolerated, but do not write forbidden commands literally in Bash calls.
The guard reads the current branch before the command runs, so switch branch and commit in separate Bash calls.
`.env.example` is denied to the Read tool by the `Read(./.env.*)` / `Read(**/.env.*)` rules (deny rules cannot carve
exceptions); read it with `cat .env.example` via Bash instead (the guard allows it). The same rules also block
copying it (`cp .env.example .env`), so the agent never creates `.env`: that copy is a human setup step, and agent
and CI runs use `.env.example` as the dummy fallback (M1 plan, decision D1).

## Lead checkpoints the agent must never do
Exception, M1 closeout only (Lead, 2026-12-14): checkpoints 1 and 3 were Claude-executed and Lead-reviewed
(`docs/agentic-log/m1-checkpoints.md`), and the Lead accepted them. This is not a precedent: it covers only the
2026-12-14 drills recorded there. Every other checkpoint, in M1 or later, stays Lead-only unless the Lead grants a
new, explicit exception recorded in this file.

1. Diagnose a deliberately broken s3a config.
2. Author one Gold dbt model and its tests.
3. Kill a run mid-write and prove rerun safety.
4. M0 only: the Lead push drill.

## Commands
- `make install` - `uv sync` and install the pre-commit hook
- `make check` - lint, format-check, typecheck, test (run before every commit; CI job `fast` runs the same)
- `make format`, `make lint`, `make typecheck`, `make test` - individual steps
- `make up`, `make down`, `make shell`, `make bucket` - local Compose stack (SeaweedFS + pipeline)
- `make test-integration` - integration tests inside the pipeline container (needs `make up`)
- `python -m telemetry.cli {generate --profile P | ingest --source S | gate --source S}` - pipeline
  stages, run inside the pipeline container (`make shell`)
- `dbt build --project-dir dbt --profiles-dir dbt/profiles` - Silver and Gold models and tests, in the pipeline
  container after `ingest` and `gate`

## Working rules
- TDD: write a failing test first, watch it fail, then implement. Bug fixes start with a regression test.
- Never weaken a gate (tests, lint, types, hooks, CI, branch protection). If a gate is wrong, propose the change in a PR for the Lead.
- Label claims in PR text as **verified** (you ran it, with evidence) or **assumed** (not run or not checked).
- Approved dependencies only; anything else needs Lead approval. Runtime: pyspark, delta-spark, dbt-core,
  dbt-spark[session], pydantic, pyyaml, numpy, pyarrow. Dev: ruff, mypy, pytest, pre-commit, types-PyYAML.
- Every PR fills the template, including an agentic-log entry when an intervention occurred.

## Where things live
- Specs: `docs/superpowers/specs/`; plans: `docs/superpowers/plans/`
- ADRs: `docs/adr/` (template and index there)
- Evidence log: `docs/agentic-log/` (`interventions.md`, `time.md`, `model-routing.md`)

## PR review (effective 2026-12-02, after M0)
- The main agent does planning, implementation and fixes. Subagents are used only for review: exactly one
  `code-reviewer` (`.claude/agents/code-reviewer.md`, read-only) per review round, never several in parallel.
  Any other subagent needs the Lead's explicit approval. When a Superpowers plan asks for an execution
  method, choose inline (`superpowers:executing-plans`).
- Every PR, docs-only included, gets a review before it is called ready. Dispatch the `code-reviewer` with
  the `superpowers:requesting-code-review` template and a review package written outside the repo: PR number,
  PR head SHA from `gh pr view`, local `HEAD`, `git status --porcelain` (must be empty), commit list, full diff.
  The checkout must be at the PR head while the reviewer runs.
- Model: always pass it on the dispatch: `model: sonnet` by default, `model: opus` for security-sensitive
  changes (hooks, permissions, agent definitions, CI, credentials, IAM, Terraform), per
  `docs/agentic-log/model-routing.md`.
- Evaluate every finding with `superpowers:receiving-code-review`; record a reason for each one rejected.
  Fix blocking findings within the approved scope and rerun `make check`. Material fixes get a follow-up
  review round; after 3 rounds, stop and bring it to the Lead.
- Ready to merge only when the reviewed SHA equals the PR head and required CI is green on that SHA.
- Keep PRs small and focused: review happens per PR, not per task.
- Report every PR with the PR template's executive summary, in the PR body and in the session.
- Log each review round in `model-routing.md` (model, tokens, duration, verdict, finding counts, `advisor` calls
  from the reviewer's session record) and changes it caused in `interventions.md`. The rows land in the next PR,
  because committing them in the reviewed PR would change its head SHA; until then the PR body is the record.
  The reviewer inherits the `advisor` tool outside its allowlist; tokens spent through it may not appear in the
  logged count. Token or cost savings of this workflow are unverified until M1 data exists.

## Model routing
Always pass `model` explicitly on every subagent dispatch, because an omitted model inherits the orchestrator's.
Policy and dispatch table: `docs/agentic-log/model-routing.md`. Log every dispatch there.
