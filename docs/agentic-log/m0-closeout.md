# M0 closeout

Milestone: M0 Foundations (spec section 9). Plan: `docs/superpowers/plans/2026-11-28-m0-foundations-and-spike.md`.
Closed 2026-11-30. State of `main` at closeout: `e1363d4` (PRs #1, #2 and #3 merged by the Lead).

## Acceptance criteria

Spec section 9 lists three M0 criteria:

| Criterion (spec section 9) | Result | Evidence |
|---|---|---|
| A trivial PR passes all required checks | Met, verified | PR #2 and PR #3: `fast` passed; push CI on `main` passed after both merges |
| The hook demonstrably blocks a commit on main | Met, verified | Guard hook exits 2 for a commit command on `main` ("git commit is not allowed on main"); it also blocked real agent commands live during M0 |
| The Lead merges it | Met, verified | PRs #1, #2 and #3 merged by the Lead (GitHub merge records) |

Additional M0 deliverables, from the M0 plan rather than spec section 9:

| Deliverable (source) | Result | Evidence |
|---|---|---|
| Branch protection on `main` (plan Task 6) | Met, verified | Required check `fast` (strict), enforce admins, 0 approvals, no force-push or deletion (read back via the GitHub API) |
| Push drill (plan Task 6, Lead checkpoint) | Met, Lead-reported | Direct push to `main` rejected with GH006 (PR and `fast` required) |
| Gate on `main` (plan Task 6, Step 5) | Met, verified | `uv sync --frozen`, `uv lock --check`, `make check`: 61 passed |
| Spike proves the stack, recorded as an ADR (plan Task 7) | Met, verified (agent-run spike) | ADR-0002 Accepted by the Lead: Spark 3.5.3, Delta 3.3.2, hadoop-aws 3.3.4, dbt-core 1.12.7, dbt-spark 1.11.1, SeaweedFS 4.55 |

PR #1 (spec and plan) merged before branch protection was applied, so no required check ran on it.

## Effort

27 subagent dispatches, 1.29M subagent tokens (Opus 30%), about 39 min of subagent time. Lead active time and
the per-session split are in [time.md](time.md); per-dispatch detail is in [model-routing.md](model-routing.md).
21 interventions are logged in [interventions.md](interventions.md): AI review caught 8, the builder check 4, the guard hook 3
(false positives), the Lead 3, and controller self-checks 3.

## Known limitations

- The guard hook and deny rules are a convenience layer, not a security boundary. Branch protection guards
  pushes to `main`, not merges: the agent works with the Lead's gh credentials and 0 approvals are required.
- Delta on s3a (S3SingleDriverLogStore) is safe for one Spark driver at a time across the whole lake, so stages
  must run in sequence.
- The stack is verified on arm64 (Mac) only; the amd64 CI image build arrives in M1.
- dbt-spark `session` mode is dev-only; the Derby metastore is single-process.
- SeaweedFS 4.55 logs an STS error at startup (`no signing key found for STS service`). It did not affect the
  operations the spike tested (S3 requests with static keys), but its cause and impact remain uninvestigated.

## Unverified assumptions

- The PostToolUse quality hook has run only through direct invocation, not yet in a live agent edit session.
- ADR-0002: Delta 3.3.x is assumed to be built against an earlier Spark 3.5.x patch. Observed only that pyspark 3.5.6
  fails and 3.5.3 passes; 3.5.4 and 3.5.5 are untested.
- The spike image downloaded a uv-managed CPython 3.12 (acknowledged by the Lead on 2026-11-30
  in the request for this closeout; Lead-reported).

## Technical debt carried into M1

Fix first (blocks M1's documented setup):
- Guard false positive: the setup copy of `.env.example` to `.env` is blocked.
- Guard false positive: quoted text whose last path segment starts with the dotenv name is treated as a dotenv path.

ADR-0002 follow-ups (ADR-0001 rule: accepted ADRs get only typo and link fixes, so substantive changes go in a new
ADR or in the code):
- Hard-code the jar SHA-1 checksums in the Dockerfile.
- State that hadoop-aws 3.3.4 matches pyspark's bundled Hadoop.
- Pin dbt and the other runtime packages exactly in `uv.lock`.
- Wording-only items (impersonal voice, the pre-commit note, which run produced the quoted error) are dropped:
  ADR-0001 does not allow wording changes to an accepted ADR. Any that still matter go in the next ADR on the stack.

Deferred review minors (from the M0 ledger):
- Guard hook: `git commit -n` (short form of `--no-verify`), `git push --all/--mirror`, wrappers such as
  `env`/`nohup` not unwrapped, `gh api graphql` merge mutation, non-string command input.
- Post-edit hook: timeout is not a hard limit (child keeps pipes); no `MultiEdit` matcher; untested timeout paths.
- Deny prefixes miss `-f`, `rm -fr` and `--volumes` variants.
- CI: `persist-credentials: false` on checkout; a Python 3.11 parse check for the hooks.

Scheduled for M1 by the spec:
- Make the `integration` and `dbt` CI checks required.
- Add `types-PyYAML` together with `pyyaml`.
