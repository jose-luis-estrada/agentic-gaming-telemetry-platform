# Model routing

## Current policy (effective 2026-12-02)

The main agent (Opus) plans, implements and fixes directly. The only routine subagent is the read-only
`code-reviewer` (`.claude/agents/code-reviewer.md`): exactly one per review round, never in parallel, on
Sonnet by default. Security-sensitive PRs (hooks, permissions, agent definitions, CI, credentials,
IAM, Terraform) are reviewed on Opus. Any other subagent needs the Lead's explicit approval. The workflow
rules are in `CLAUDE.md` ("PR review").

Every review round is logged in the review table at the end of this file. Whether this workflow saves tokens or
cost compared with M0 is unverified until there is enough M1 data to compare.

## M0 policy (2026-11-28 to 2026-11-29, historical)

The policy and tables below describe how M0 was built and are kept unchanged as the baseline.

The orchestrator stays on Opus. Every subagent dispatch names its `model` explicitly, because an omitted model inherits Opus. Fork-type subagents are not used for routine work, since they always run on Opus. Sonnet is the floor for implementers and reviewers: the plan's steps are prose plus signatures rather than complete code, and Superpowers 7.0.2 warns that the cheapest tier takes 2-3x the turns on multi-step work. Haiku is used only for read-only Explore lookups.

| Task | Implementer | Task review | Why |
|---|---|---|---|
| 1 Skeleton | sonnet | sonnet | config, fully specified |
| 2 Guard hook | sonnet | **opus** | security guardrail; a false negative defeats the approval boundary |
| 3 Post-edit hook + settings | sonnet | **opus** | permissions/deny rules are security-sensitive |
| 4 CI | sonnet | **opus** | supply chain (action SHA pins, token permissions) |
| 5 Docs/templates | sonnet | sonnet | prose, low risk |
| 6 PR + branch protection | orchestrator (opus) | Lead | needs Lead approvals; GitHub settings |
| 7 Spike | sonnet | **opus** (ADR-0002) | version debugging escalates readily |
| Final whole-branch review | - | **opus** | judgment task (Superpowers rule) |

Escalation:
- An implementer reports BLOCKED for lack of reasoning (not lack of context), or fix-loop round 4 is reached: re-dispatch one tier up (haiku, sonnet, opus).
- Same failure twice on Opus: stop and bring it to the Lead.

## M0 dispatch table (historical)

Every dispatch is logged here. Rows after the final review are appended by the controller.

| Date | Task | Role | Model | Tokens | Tool uses | Duration | Outcome | Escalated? |
|---|---|---|---|---|---|---|---|---|
| 2026-11-28 | brainstorm | builder-check reviewer | opus (inherited, no model set) | 25,922 | 1 | 47 s | 6 questions, 4 technical corrections | n/a |
| 2026-11-28 | T1 | implementer | sonnet | 37,718 | 7 | 29 s | DONE 32204a1 | no |
| 2026-11-28 | T1 | task reviewer | sonnet | 41,650 | 6 | 17 s | Approved, 3 minor | no |
| 2026-11-28 | T2 | implementer | sonnet | 41,701 | 6 | 44 s | DONE 65f740b (self-reported gap: `git commit -n`) | no |
| 2026-11-28 | T2 | task reviewer | opus | 47,313 | 3 | 64 s | Needs fixes: 2 Important (HEAD push on main; 2>&1 redirection bypass), 7 minor | no |
| 2026-11-28 | T2 | fix round 1 implementer (resumed) | sonnet | 45,346 | 3 | 18 s | DONE 93f011b | no |
| 2026-11-28 | T2 | scoped re-review | sonnet | 39,304 | 3 | 17 s | 2/2 ADDRESSED | no |
| 2026-11-28 | T3 | implementer | sonnet | 41,037 | 6 | 30 s | DONE 6c40fe4 | no |
| 2026-11-28 | T3 | task reviewer | opus | 50,510 | 4 | 81 s | Approved + 1 Important (deny rules miss Bash dotenv reads and gh -R / gh api merge paths), 6 minor | no |
| 2026-11-28 | T3 | fix round 1 implementer (resumed x2) | sonnet | 48,189 + 52,615 | 4 + 8 | 20 s + 50 s | DONE 75438a6, 0f4f8b9 (incl. live heredoc false positive) | no |
| 2026-11-28 | T3 | scoped re-review r1 | opus | 47,193 | 4 | 67 s | 1/2 addressed; found new here-string bypass | no |
| 2026-11-28 | T3 | fix round 2 implementer (resumed) | sonnet | 57,578 | 3 | 24 s | DONE 478c92a | no |
| 2026-11-28 | T3 | scoped re-review r2 | opus | 43,162 | 5 | 38 s | 4/4 ADDRESSED | no |
| 2026-11-28 | T4 | implementer | sonnet | 35,835 | 5 | 18 s | DONE 08e13e9 | no |
| 2026-11-28 | T4 | task reviewer | opus | 41,175 | 4 | 37 s | Needs fixes: 1 Important (nonexistent setup-uv input python-version-file), 3 minor | no |
| 2026-11-28 | T4 | fix round 1 implementer (resumed) | sonnet | 37,425 | 2 | 9 s | DONE fa76fcf | no |
| 2026-11-28 | T4 | scoped re-review | sonnet | 35,441 | 3 | 7 s | 1/1 ADDRESSED | no |
| 2026-11-28 | T5 | implementer | sonnet | 54,214 | 16 | 57 s | DONE 4d705e3 | no |
| 2026-11-28 | T5 | task reviewer | sonnet | 55,766 | 9 | 25 s | Approved, 3 minor | no |
| 2026-11-28 | final | whole-branch reviewer | opus | 83,985 | 13 | 848 s (incl. wait on Lead permission prompt) | Ready to merge; 5 minor; clean-clone make check ✅ (after Lead mktemp instruction) | no |
| 2026-11-28 | final | fix-wave implementer | sonnet | 44,036 | 5 | 26 s | DONE 6937673 | no |
| 2026-11-28 | final | fix-wave re-review | sonnet | 47,619 | 7 | 16 s | 8/8 ADDRESSED | no |
| 2026-11-29 | T7 | spike implementer | sonnet | 70,134 | 35 | 686 s (incl. image builds) | DONE_WITH_CONCERNS: Spark 3.5 stack works; pyspark 3.5.6 fails, 3.5.3 pinned; ADR-0002 = PR #3 | no |
| 2026-11-29 | T7 | ADR reviewer | opus | 48,598 | 4 | 47 s | Needs fixes: 2 Important (missing limitations; assumption stated as fact), 6 minor | no |
| 2026-11-29 | T7 | ADR fix round 1 (resumed) | sonnet | 74,117 | 2 | 18 s | DONE a4597c5 | no |
| 2026-11-29 | T7 | ADR scoped re-review | sonnet | 39,368 | 4 | 10 s | 3/3 ADDRESSED | no |

M0 totals: 27 dispatches (26 table rows: the T3 fix round 1 row covers two resumed dispatches),
1,286,951 subagent tokens (Opus 387,858, 30.1%), about 39 min of subagent time (2,350 s, including the
848 s final review that waited on a Lead permission prompt). Durations are the dispatch records'
milliseconds rounded to the nearest second (final review: 847,890 ms). Orchestrator time is not captured.

## Review dispatches (after M0)

One row per review round. The first row predates the current policy: it used a general-purpose subagent,
and PR #4 merged at the reviewed SHA before its fixes (verified with `gh pr view 4`); those fixes are in
PR #6. Tokens and duration come from the subagent's completion record (duration rounded to the nearest
second). Findings are counted as Critical/Important/Minor.

Advisor calls are counted from the reviewer's session record. The reviewer inherits the server-side `advisor`
tool (it consults Opus) outside its tool allowlist; tokens spent through it may not appear in the Tokens column,
so a non-zero count is an observability limitation of that row. Rows are added in the PR after the one reviewed,
because committing them in the reviewed PR would change its head SHA.

| Date | PR | Round | Model | Tokens | Tool uses | Duration | Verdict | Findings C/I/M | Advisor calls | Reviewed SHA |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-01 | #4 | 1 | sonnet (general-purpose, pre-policy) | 54,104 | 6 | 46 s | With fixes; merged before fixes | 0/2/6 | 0 | 5708c18 |
| 2026-12-02 | #5 | 1 | sonnet | 19,352 | 3 | 27 s | With fixes | 0/0/7 | 0 | fffa9c9 |
| 2026-12-02 | #5 | 2 (scoped to fixes) | sonnet | 13,107 | 4 | 14 s | Ready | 0/0/2 | 0 | 8edb376 |
| 2026-12-02 | #5 | 3 (final, Lead-requested) | opus | 27,846 | 12 | 60 s | Ready to merge | 0/0/5 | 0 | 8edb376 |
| 2026-12-02 | #6 | 1 | opus | 52,588 | 21 | 99 s | With fixes | 0/0/8 | 0 | f7420bd |
| 2026-12-02 | #6 | 2 (scoped to fixes) | opus | 38,699 | 8 | 50 s | With fixes | 0/0/3 | 0 | 626cc92 |
| 2026-12-02 | #6 | 3 (scoped to fixes, final) | opus | 24,956 | 6 | 25 s | Ready to merge | 0/0/0 | 0 | 4c6b016 |
| 2026-12-03 | #7 | 1 | opus | 50,859 | 7 | 109 s | With fixes | 0/1/4 | 0 | 4a66a21 |
| 2026-12-03 | #7 | 2 (scoped to fixes) | opus | 32,228 | 7 | 118 s | With fixes | 0/1/4 | 0 | 345ff01 |
| 2026-12-03 | #7 | 3 (scoped to fixes) | opus | 37,938 | 7 | 101 s | With fixes | 0/1/3 | 0 | f8e53c7 |
| 2026-12-03 | #7 | 4 (scoped to fixes; one-time Lead exception to the 3-round limit) | opus | 28,147 | 6 | 70 s | Ready to merge | 0/0/2 | 0 | 91635a9 |
| 2026-12-03 | #8 | 1 | opus | 73,899 | 26 | 217 s | With fixes | 0/3/12 | 0 | b9a606c |
| 2026-12-03 | #8 | 2 (scoped to fixes) | opus | 43,144 | 16 | 120 s | Ready to merge | 0/0/5 | 0 | b7e7a8f |
| 2026-12-07 | #9 | 1 | sonnet | 37,852 | 8 | 53 s | With fixes | 0/1/7 | 0 | 2a538ba |
| 2026-12-07 | #9 | 2 (scoped to fixes) | sonnet | 21,585 | 6 | 31 s | Ready to merge | 0/0/3 | 0 | 8ad3ccc |
| 2026-12-07 | #9 | 3 (scoped to Lead-decision changes, final) | sonnet | 19,922 | 6 | 24 s | Ready to merge | 0/0/2 | 0 | 35d8150 |
| 2026-12-08 | #10 | 1 | sonnet | 51,498 | 9 | 90 s | Ready to merge | 0/0/9 | 0 | 009bb1d |
| 2026-12-08 | #10 | 2 (scoped to the Lead-approved row-count correction) | sonnet | 27,549 | 10 | 39 s | Ready to merge | 0/0/2 | 0 | a84ea79 |
| 2026-12-08 | #11 | 1 | sonnet | 41,453 | 7 | 59 s | With fixes | 0/2/7 | 0 | 36c4bf5 |
| 2026-12-08 | #11 | 2 (scoped to fixes) | sonnet | 27,713 | 11 | 40 s | Ready to merge | 0/0/3 | 0 | 07c573f |
| 2026-12-08 | #12 | 1 | sonnet | 44,771 | 10 | 79 s | Ready to merge | 0/0/6 | 0 | 373452a |
| 2026-12-08 | #12 | 2 (scoped to fixes) | sonnet | 29,652 | 14 | 55 s | Ready to merge | 0/0/3 | 0 | 6544619 |
| 2026-12-08 | #13 | 1 | sonnet | 60,345 | 14 | 72 s | With fixes | 1/0/5 | 0 | fae5c66 |
| 2026-12-08 | #13 | 2 (scoped to fixes) | sonnet | 47,518 | 14 | 38 s | Ready to merge | 0/0/2 | 0 | 795eb33 |
| 2026-12-08 | #13 | 3 (final, scoped to the docs commit) | sonnet | 29,314 | 13 | 31 s | Ready | 0/0/2 | 0 | f46bd38 |
| 2026-12-09 | Checkpoint 2, pre-PR (Lead-requested; uncommitted working tree on `feat/game-health-daily`) | 1 | sonnet | 26,386 | 9 | 32 s | With fixes | 1/3/4 | 0 | working tree on 9f6595d |
| 2026-12-09 | #14 | 1 | sonnet | 33,508 | 11 | 45 s | Ready to merge | 0/0/4 | 0 | dff0034 |
| 2026-12-12 | #15 | 1 | sonnet | 61,604 | 7 | 58 s | With fixes | 0/1/5 | 0 | 1c05fe2 |
| 2026-12-12 | #15 | 2 (scoped to fixes) | sonnet | 28,061 | 6 | 33 s | Ready to merge | 0/0/3 | 0 | c6eb42f |
| 2026-12-13 | #15 | 3 (scoped to commits after r2; final) | sonnet | 31,015 | 10 | 45 s | With fixes | 0/0/4 | 0 | 2d5a451 |
| 2026-12-14 | #16 | 1 | sonnet | 110,943 | 44 | 98 s | With fixes | 0/2/7 | 0 | 3e4c52b |
| 2026-12-14 | #16 | 2 (scoped to fixes) | sonnet | 27,828 | 8 | 27 s | With fixes | 0/0/3 | 0 | b700fb6 |
| 2026-12-14 | #16 | 3 (scoped to fixes; final) | sonnet | 17,211 | 4 | 12 s | Ready to merge | 0/0/1 | 0 | a4e2099 |
| 2026-12-14 | #17 | 1 | opus | 56,719 | 25 | 190 s | With fixes | 0/1/7 | 0 | a8c445f |
| 2026-12-14 | #17 | 2 (scoped to fixes; final) | opus | 41,842 | 16 | 66 s | Ready to merge | 0/0/2 | 0 | dec8484 |
| 2026-12-15 | #18 | 1 | opus | 46,211 | 19 | 102 s | With fixes | 0/0/8 | 0 | e006f02 |
| 2026-12-15 | #18 | 2 (scoped to fixes; final) | opus | 27,236 | 12 | 56 s | Ready to merge | 0/0/4 | 0 | 86c24ab |
| 2026-12-15 | #19 | 1 | opus | 93,809 | 44 | 178 s | With fixes | 0/4/7 | 0 | 776f5ee |
| 2026-12-15 | #19 | 2 (scoped to fixes) | opus | 49,479 | 21 | 82 s | Ready to merge | 0/0/1 | 0 | ea43dfc |
| 2026-12-15 | #19 | 3 (scoped to fixes) | opus | 17,072 | 4 | 20 s | Ready to merge | 0/0/0 | 0 | ea9b6da |
