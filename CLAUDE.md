# CLAUDE.md

Project instructions for the coding agent. Spec: `docs/superpowers/specs/2026-11-28-platform-design.md`.

## Roles
- **Lead** (human): reviews and merges PRs, owns GitHub settings, approves new dependencies, does the Lead checkpoints below.
- **Agent** (you): implements on feature branches via the Superpowers flow (spec, plan, subagent-driven development with TDD, agent code review, PR). The Lead reviews and merges.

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
exceptions); read it with `cat .env.example` via Bash instead (the guard allows it).

## Lead checkpoints the agent must never do
1. Diagnose a deliberately broken s3a config.
2. Author one Gold dbt model and its tests.
3. Kill a run mid-write and prove rerun safety.
4. M0 only: the Lead push drill.

## Commands
- `make install` - `uv sync` and install the pre-commit hook
- `make check` - lint, format-check, typecheck, test (run before every commit; CI job `fast` runs the same)
- `make format`, `make lint`, `make typecheck`, `make test` - individual steps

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

## Model routing
Always pass `model` explicitly on every subagent dispatch, because an omitted model inherits the orchestrator's.
Policy and dispatch table: `docs/agentic-log/model-routing.md`. Log every dispatch there.
