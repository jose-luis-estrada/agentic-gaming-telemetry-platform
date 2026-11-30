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
| 2026-11-29 | T7 spike (Sonnet) | Guard hook blocked the documented setup copy of `.env.example` to `.env` (exemption broken in practice; fails closed) | hook (live false positive) | Spike used `--env-file` on the example file; fix carried to M1 |
| 2026-11-29 | Controller ledger write (Opus) | Guard hook blocked a quoted text argument whose last path segment starts with the dotenv name (fails closed) | hook (live false positive) | Worked around with the Edit tool; fix carried to M1 |
| 2026-11-29 | T6 PR stacking (controller) | PR #2 was stacked on PR #1, whose branch predates CI, so the required `fast` check could never report on #1 | controller (while applying branch protection) | PR #2 retargeted to `main`; Lead merged #1 before protection was applied |
| 2026-11-29 | T7 ADR-0002 draft (Sonnet) | Missing limitations (single-driver Delta on s3a, arm64-only verification); an unverified compatibility claim stated as fact; dbt pins unsourced | AI review (Opus ADR review) | Fixed a4597c5 |
| 2026-11-29 | T5 time log (Sonnet) | Agent minutes for T1-T5 written as ~1.4 although the row's own note sums 652 s (~10.9 min); the promised final-review time was never appended | controller (M0 closeout reconciliation) | Corrected in the M0 closeout PR; Lead minutes untouched |
| 2026-11-30 | M0 closeout reconciliation (Opus orchestrator) | Durations re-extracted from dispatch records were truncated, not rounded (final review 847 s vs the logged 848 s; three new rows each 1 s low; total 2,337 s vs 2,350 s) | Lead (PR #4 review) | All rows use the records' milliseconds rounded to the nearest second (847,890 ms = 848 s) |
| 2026-11-30 | M0 closeout record (Opus orchestrator) | Called the SeaweedFS STS startup error "harmless", which was never investigated (ADR-0002 says "unreviewed") | Lead (PR #4 review) | Reworded: did not affect the tested operations; remains uninvestigated |
