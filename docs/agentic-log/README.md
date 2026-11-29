# Agentic log

Evidence of how agent-assisted development is going in this project.

- [interventions.md](interventions.md): problems in agent work, who or what caught them, and the fix.
- [time.md](time.md): Lead active minutes and agent execution time per session. The Lead fills in active minutes.
- [model-routing.md](model-routing.md): model routing policy and a table of every subagent dispatch.

Hook evidence (direct-invocation transcripts of the guard and post-edit hooks) is recorded below.

## Hook evidence

Guard hook (PreToolUse JSON for `git commit --allow-empty -m test --no-verify`):

```
Blocked by guard_bash: --no-verify is not allowed; fix the failing hook instead of skipping it.
exit=2
```

Post-edit hook (temporary `src/_tmp_bad.py` with an unused import and an int returned as str; deleted afterwards):

```
$ uv run ruff check .../src/_tmp_bad.py -> F401 `os` imported but unused
$ uv run mypy .../src/_tmp_bad.py -> error: Incompatible return value type (got "int", expected "str") [return-value]
exit=2
```

`ruff format` ran first and auto-fixed formatting, as intended.

The guard hook was also seen live in a Claude Code session, where it blocked a Bash call (a false positive on
heredoc text, since fixed). Hooks are a convenience layer. Server-side branch protection is the real guard for pushes and commits to `main`, but
not a backstop for merges: the agent uses the Lead's gh credentials and protection requires 0 approvals, so the
"never merge" boundary rests on the guard hook, the deny rule and instructions.
