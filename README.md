# Agentic Gaming Telemetry Platform

A local lakehouse for gaming telemetry (Spark, Delta, dbt, SeaweedFS), built as an exercise in
agent-assisted engineering: a coding agent implements under explicit guardrails, and a human Lead
reviews and merges. The agentic workflow is documented as evidence in `docs/agentic-log/`.

## Status

**M0 (foundations) is in progress.** No data pipeline exists yet: the repository currently holds the
Python project skeleton, quality tooling, agent guardrail hooks, CI skeleton, and docs. The
pipeline arrives in later milestones (see the spec).

## Dev setup

Requires [uv](https://docs.astral.sh/uv/).

```
make install   # uv sync, and installs the pre-commit hook
make check     # lint, format-check, typecheck, test
```

## Workflow

Work happens on feature branches and lands through pull requests. CI job `fast` must pass, and the
Lead reviews and merges. Direct commits and pushes to `main` are not allowed. See `CLAUDE.md` for
the agent's rules and autonomy boundaries.

## Links

- Spec (including milestones): [docs/superpowers/specs/2026-11-28-platform-design.md](docs/superpowers/specs/2026-11-28-platform-design.md)
- ADRs: [docs/adr/](docs/adr/README.md)
- Agentic log: [docs/agentic-log/](docs/agentic-log/README.md)
