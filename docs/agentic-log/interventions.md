# Interventions

Cases where agent work needed correction. "Caught by" is one of: hook, CI, test, AI review, Lead, builder check.

| Date | Agent action | Issue | Caught by | Resolution |
|---|---|---|---|---|
| 2026-11-28 | Design draft (Opus orchestrator) | Delta single-writer limit described as "one writer per table"; actually one Spark driver/JVM across the lake | builder check (Opus reviewer subagent) | Spec corrected: stages run strictly sequentially |
| 2026-11-28 | Design draft | "CI uses the same image" was wrong across arm64 (Mac) vs amd64 (GitHub runners) | builder check | Spec: same Dockerfile, built per arch |
| 2026-11-28 | Design draft | Branch protection "1 approval" impossible: agent uses Lead's gh account; GitHub forbids self-approval | builder check | Lead decision: required checks + 0 approvals; Lead merges; agent denied `gh pr merge` |
| 2026-11-28 | Design draft | Deny rule `git push * main` bypassable (`HEAD:main`, bare push) | builder check | Hook + server-side branch protection documented as real guard |
| 2026-11-28 | Brainstorm subagent dispatch | Builder-check reviewer dispatched without explicit model, so it silently inherited Opus | controller self-audit (Superpowers model-selection rule) | Routing policy: every dispatch names `model` |
| 2026-11-28 | T2 guard hook (Sonnet) | `git push -u origin HEAD` on main allowed | AI review (Opus task review) | Fixed 93f011b, tests added |
| 2026-11-28 | T2 guard hook (Sonnet) | `2>&1` redirections made bare `git push` on main pass | AI review (Opus task review) | Fixed 93f011b |
| 2026-11-28 | T3 settings (plan text) | Plan's literal deny strings did not enforce the spec: `cat .env` via Bash, `gh -R o/r pr merge`, `gh api .../merge` all allowed | AI review (Opus task review; plan-mandated finding, controller ruled spec intent binding) | Fixed 75438a6 |
| 2026-11-28 | T3 guard hook | Heredoc body text parsed as commands, blocking a legitimate controller ledger write | hook (live, in the controller's session; false positive) | Fixed 0f4f8b9 |
| 2026-11-28 | T3 heredoc fix (Sonnet) | Fix introduced a new bypass: here-string `<<<` hid all following lines; `cat < .env` still allowed | AI review (Opus scoped re-review) | Fixed 478c92a |
| 2026-11-28 | T4 CI (Sonnet; induced by controller dispatch wording) | Nonexistent setup-uv input `python-version-file` (silent warning each run) | AI review (Opus task review, checked against action.yml at pinned SHA) | Fixed fa76fcf |
| 2026-11-28 | T1 Makefile | `check` duplicated sub-target commands (CI/local drift risk) | AI review (Sonnet task review, minor) | Folded into T4 |
| 2026-11-28 | Final whole-branch reviewer (Opus) attempted `rm -rf` on a directory during clean-checkout verification | Destructive command | Lead (via `ask` permission rule prompt) | Lead declined; instructed `mktemp -d` fresh temp dir instead; verification re-run there, nothing deleted |
| 2026-11-28 | Docs (T3/T5) | Docs claimed branch protection backstops merges; false under single-account, 0-approval setup | AI review (final whole-branch, Opus) | Docs corrected (this fix wave) |
