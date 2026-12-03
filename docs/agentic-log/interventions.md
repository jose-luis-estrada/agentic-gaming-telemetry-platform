# Interventions

Cases where agent work needed correction. "Caught by" is one of: hook, CI, test, AI review, Lead, builder check,
controller (the orchestrating or main agent checking its own or a subagent's work).

## M0 (2026-11-28 to 2026-11-30, historical)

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
| 2026-11-30 | M0 closeout reconciliation (Opus orchestrator) | Durations re-extracted from dispatch records were truncated, not rounded, so each row could read up to 1 s low (final review 847 s vs the logged 848 s; three new rows each 1 s low). Truncating all 27 dispatches sums to 2,337 s instead of 2,350 s | Lead (PR #4 review) | All rows use the records' milliseconds rounded to the nearest second (847,890 ms = 848 s) |
| 2026-11-30 | M0 closeout record (Opus orchestrator) | Called the SeaweedFS STS startup error "harmless", which was never investigated (ADR-0002 says "unreviewed") | Lead (PR #4 review) | Reworded: did not affect the tested operations; remains uninvestigated |

## After M0 (review workflow effective 2026-12-02)

One read-only `code-reviewer` per PR review round (see `CLAUDE.md`, "PR review"). The PR #4 row predates the
policy: its reviewer was a general-purpose subagent.

| Date | Agent action | Issue | Caught by | Resolution |
|---|---|---|---|---|
| 2026-12-01 | M0 closeout, PR #4 (Opus main agent) | Acceptance table labelled every row "spec section 9" although the spec lists three M0 criteria; CPython acknowledgement not cited; 6 minor labelling and wording issues | AI review (Sonnet, PR #4 round 1) | PR #4 merged at the reviewed SHA before fixes; all 8 fixed in PR #6 |
| 2026-12-02 | Reviewer agent file, PR #5 (main agent) | Said the reviewer has "only Read, Grep and Glob" while the runtime also supplies a hand-back tool and the inherited `advisor` | controller (reviewer session record) | Fixed 8edb376 |
| 2026-12-02 | Review package, PR #5 (main agent) | `gh` reported a stale PR head right after a push (fffa9c9 vs local 8edb376) | controller (SHA comparison) | Waited until the `gh` head equalled local `HEAD`, then rebuilt the package |
| 2026-12-02 | Workflow draft, PR #5 (main agent) | Opus override wording ambiguous; SHA check consistency-only; unlabelled claim; spec and agentic-log README still described the M0 flow | AI review (Sonnet, PR #5 round 1) | First three fixed 8edb376; spec and README fixed in PR #6 |
| 2026-12-02 | Reviewer SHA check, PR #5 (main agent) | `.git` cross-check did not cover a linked worktree or detached HEAD; one over-long line | AI review (Sonnet, PR #5 round 2) | Fixed in PR #6 |
| 2026-12-02 | Model choice, PR #5 (main agent) | Rounds 1-2 ran on Sonnet although the PR changes an agent definition, which its own policy calls security-sensitive | AI review (round 1 flag) and Lead | Lead ordered a final round on Opus (round 3) |
| 2026-12-02 | Reviewer report, PR #5 round 2 (Sonnet) | Claimed MCP tools were available | controller (session record: no `mcp__` tool in the schema) | Claim rejected with evidence |
| 2026-12-02 | Reviewer report, PR #5 round 3 (Opus) | Claimed no `advisor` tool | controller (session record: `advisor` present, deferred-loading) | Recorded in the PR #5 body; `advisor` calls now logged per round |
| 2026-12-02 | Workflow policy, PR #5 (main agent) | `model-routing.md` omitted agent definitions from the security-sensitive list; model wording contradicted "always pass `model`"; logging lag and `advisor` spend not stated | AI review (Opus, PR #5 round 3) | Fixed in PR #6 |
| 2026-12-02 | Review follow-ups, PR #6 (main agent) | Missing intervention rows for PR #5 items; narrow "controller" definition; "follow-up PR" instead of "PR #6"; uncited CPython claim; over-long lines | AI review (Opus, PR #6 rounds 1-2; 11 Minor) | Fixed 626cc92 and 4c6b016; one finding rejected and one declined, with reasons in the PR #6 body |
| 2026-12-03 | Guard hook diagnosis, M1 PR 1 (main agent) | The M0 setup-copy "hook false positive" was not the hook: the hook allows the copy, and Claude Code's `Read(./.env.*)` deny rules refuse it before the hook runs | controller (unit probe plus live reproduction) | Deny rules kept (Lead decision D1); the agent never creates `.env`; `CLAUDE.md` updated |
| 2026-12-03 | Guard hook design, M1 PR 1 (main agent) | The plan's first fix (treat any multi-word token as text) would have allowed `eval "cat infra/.env"`, which is blocked today | controller (design check before implementing) | Text exemption limited to unpiped `echo`/`printf`; regression tests added |
| 2026-12-03 | Guard hook, M1 PR 1 (main agent) | Quoted prose naming a dotenv path was blocked (M0 false positive); a dotenv read inside a quoted `$(...)` was allowed (`echo "$(cat .env)"`) | test (new regression cases, RED before the fix) | Fixed e464d88 |
| 2026-12-03 | Guard hook, PR #7 (main agent) | The echo/printf prose exemption let through forms the old hook blocked: unquoted `$(...)`, a subshell piped to `sh`, process substitution, `printf -v` | AI review (Opus, PR #7 round 1) | Partially fixed 6b4ee95 (those shapes), extended 49fbfd4, nested shells f201477; `printf ... > file` then run accepted as a residual by the Lead (2026-12-03) |
| 2026-12-03 | Guard hook, PR #7 (main agent) | The round-1 fix still listed dangerous shapes; brace groups piped to `sh`, `$_`, `eval "$_"`, spaced backticks and a FIFO read by a background shell still executed prose | AI review (Opus, PR #7 round 2) | Fixed 49fbfd4: prose is exempt only when every segment is echo/printf; regression tests added. Nested-shell case: next row |
| 2026-12-03 | Guard hook, PR #7 (main agent) | The `sh -c` recursion recomputed the prose exemption, so `sh -c 'echo "cat infra/.env"' \| sh` and two similar forms were allowed while `main` blocks them | AI review (Opus, PR #7 round 3) | Lead authorized a fix and a fourth review round as a one-time exception to the 3-round limit; fixed f201477 with 3 RED-first tests |
| 2026-12-03 | D5 dependency proposal, M1 PR 2 (main agent) | The compatibility check resolved only the runtime set, not the dev group: dbt-core 1.11.17 needs pathspec<0.13 while the mypy 2.4.1 dev pin needs pathspec>=1.0, so the approved one-lock set could not resolve | controller (first `uv add` on the branch) | Stopped and asked the Lead; Lead chose mypy 1.19.1 (option A), recorded in ADR-0003; resolution now checked with all groups |
| 2026-12-03 | Compose credentials, PR #8 (main agent) | Shell `AWS_*` variables overrode `--env-file`, so "a real .env always wins" was false and shell (possibly real cloud) keys reached local containers | AI review (Opus, PR #8 round 1) | Reproduced with a fake shell key; Makefile now unsets both variables before Compose; verified both containers get the env-file value |
| 2026-12-03 | dbt compat test, PR #8 (main agent) | dbt anonymous usage tracking was on (outside network call) and its `.user.yml` cookie was committed | AI review (Opus, PR #8 round 1) | Tracking off in the image; cookie removed and ignored; test asserts no cookie (RED before, GREEN after) |
| 2026-12-03 | dbt compat test, PR #8 (main agent) | Row comparisons used sets, so duplicate rows from a faulty merge or overwrite would pass | AI review (Opus, PR #8 round 1) | Sorted row lists with exact counts (150, 30, 25); run-1 overwrite contents now checked |
