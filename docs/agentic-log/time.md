# Time

Lead active minutes are filled in by the Lead. Agent execution minutes come from subagent dispatch
durations in [model-routing.md](model-routing.md) (subagent time only; orchestrator time is not captured there).

| Date | Session | Lead active min | Agent exec min | Notes |
|---|---|---|---|---|
| 2026-11-27/28 | Brainstorming, design and plan (orchestrator Opus) | 120 | ~0.8 | Only the builder-check reviewer dispatch (47 s) is measured; orchestrator time not captured |
| 2026-11-28 | M0 Tasks 1-5, subagent-driven | 45 | ~25.7 | T1-T5 dispatches 652 s (~10.9 min); final review 848 s (includes a wait on a Lead permission prompt) plus fix wave and re-review 42 s. Corrected at M0 closeout (was ~1.4, an arithmetic error) |
| 2026-11-29/30 | M0 Tasks 6-7: PRs, branch protection, spike and ADR-0002 | 90 (retrospective estimate, not measured) | ~12.7 | Lead: review, learning, decisions, branch protection validation, push drill, Git troubleshooting, closeout review. Agent: T7 dispatches 761 s (spike 686 s incl. image builds; ADR review, fix and re-review 75 s); T6 was orchestrator-only (not captured) |
| 2026-12-03/15 | M1 Tasks 1-10, checkpoints 1 and 3, inline execution | pending (no reliable measurement; the Lead fills it in or leaves it blank) | ~39.8 review (measured) | Review dispatches only: 33 rounds (PR #7 to #19 round 3 and the checkpoint 2 pre-PR review), 2,390 s, in [model-routing.md](model-routing.md) (the final PR #19 round is logged with the next log change). Orchestrator implementation time and the CI and Docker run times are not captured here; CI times are in the PR bodies |
