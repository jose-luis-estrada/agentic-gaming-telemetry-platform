# M0 Foundations + Stack Spike Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A repo where agent work is guarded by tested hooks, CI and branch protection, plus a version-pinning spike whose result (ADR-0002) unblocks the M1 plan.

**Architecture:** uv-managed Python 3.12 project. Claude Code hooks are small stdlib-only Python scripts with unit-tested pure functions. GitHub Actions runs the same `make check` as local. The spike is throwaway code on a branch that is never merged; only its ADR is.

**Tech Stack:** uv, Python 3.12, ruff, mypy, pytest, pre-commit, GitHub Actions, Docker Compose (spike only), SeaweedFS, Spark/Delta/dbt-spark (spike only).

**Spec:** `docs/superpowers/specs/2026-11-28-platform-design.md`

## Global Constraints
- Python 3.12, managed with uv; `uv.lock` committed; CI installs with `uv sync --frozen`.
- Dependencies limited to the approved set: runtime pyspark, delta-spark, dbt-core, dbt-spark[session], pydantic, pyyaml, numpy, pyarrow; dev ruff, mypy, pytest, pre-commit, types-PyYAML. M0 adds only the dev set.
- mypy `strict = true` on `src/` and `.claude/hooks/`; ruff is both linter and formatter.
- Hooks are stdlib-only (they must run before `uv sync`).
- Never commit or push to `main`, never `--no-verify`, never `gh pr merge`, never read `.env*`.
- **[LEAD APPROVAL]** marks steps that change GitHub settings or download images and dependencies beyond the approved set. Stop and ask there.
- Every commit ends with a `Co-Authored-By:` line naming the model that actually wrote it (`Claude Sonnet 5.5 <noreply@anthropic.com>` for Sonnet implementers, `Claude Opus 5.5 <noreply@anthropic.com>` for the orchestrator), so git history shows the routing.

## Model routing (requested by the Lead, 2026-11-28)
The orchestrator stays on Opus. Every subagent dispatch names its `model` explicitly, because an omitted model inherits Opus. Fork-type subagents are not used for routine work, since they always run on Opus. Sonnet is the floor for implementers and reviewers: the plan's steps are prose plus signatures rather than complete code, and Superpowers 7.0.2 warns that the cheapest tier takes 2–3× the turns on multi-step work. Haiku is used only for read-only Explore lookups.

| Task | Implementer | Task review | Why |
|---|---|---|---|
| 1 Skeleton | sonnet | sonnet | config, fully specified |
| 2 Guard hook | sonnet | **opus** | security guardrail; a false negative defeats the approval boundary |
| 3 Post-edit hook + settings | sonnet | **opus** | permissions/deny rules are security-sensitive |
| 4 CI | sonnet | **opus** | supply chain (action SHA pins, token permissions) |
| 5 Docs/templates | sonnet | sonnet | prose, low risk |
| 6 PR + branch protection | orchestrator (opus) | Lead | needs Lead approvals; GitHub settings |
| 7 Spike | sonnet | **opus** (ADR-0002) | version debugging escalates readily |
| Final whole-branch review | — | **opus** | judgment task (Superpowers rule) |

Escalation:
- An implementer reports BLOCKED for lack of reasoning (not lack of context), or fix-loop round 4 is reached: re-dispatch one tier up (haiku → sonnet → opus).
- Same failure twice on Opus: stop and bring it to the Lead.

Every dispatch is logged in `docs/agentic-log/model-routing.md` (Task 5): task, role, model, tokens, tool uses, duration, outcome, escalation and reason.

## Spec deviation (flag to the Lead)
The spec says all three CI checks (`fast`, `integration`, `dbt`) are required. In M0 only `fast` exists. Making placeholder jobs required would show a green check that verifies nothing, which counts as a weakened gate. So `integration` and `dbt` become required in M1, when they contain real work. The spec line is updated to match.

## Review Focus
1. Guard hook misses a forbidden git command that is hidden in a compound command (`cd x && git commit`, `;`, newline, `bash -c "..."`). The command must still be blocked. Test in Task 2.
2. Guard hook blocks legitimate work when a branch or argument merely contains "main" (`git push -u origin feat/main-menu`, `git log main..HEAD`, `git diff main`). These must be allowed. Test in Task 2.
3. Guard hook runs outside a git repo or on a detached HEAD. It must not crash, and must not treat the state as being on main. Test in Task 2.
4. Post-edit hook runs on a deleted file, a non-Python file, or a file outside the repo. It must exit 0 and stay silent. Test in Task 3.
5. Post-edit hook is run before `uv sync` (tool missing). It must print one clear message, use a non-blocking exit code (1), and never hang. Test in Task 3.

---

### Task 1: Python project skeleton and local quality gate

**Files:**
- Create: `pyproject.toml`, `.python-version` (`3.12`), `.gitignore`, `Makefile`, `.pre-commit-config.yaml`, `src/telemetry/__init__.py`, `src/telemetry/py.typed`, `tests/unit/test_package.py`, `uv.lock` (generated)

**Interfaces:**
- Produces: `telemetry.__version__: str` (`"0.0.0"`). Make targets `install`, `format`, `lint`, `typecheck`, `test`, `check` (`check` = `lint` + format-check + `typecheck` + `test`, the exact CI command).

- [ ] **Step 1:** Write `tests/unit/test_package.py::test_package_exposes_version`, which asserts `telemetry.__version__ == "0.0.0"`.
- [ ] **Step 2:** Write `pyproject.toml`:
  - hatchling build with a `src/` layout
  - `[dependency-groups] dev` = ruff, mypy, pytest, pre-commit, with exact pins after `uv add --dev`
  - ruff: `line-length = 100`, `target-version = "py312"`, lint `select = ["E","F","I","B","UP","SIM","RUF"]`
  - mypy: `strict = true`, `files = ["src", ".claude/hooks"]`
  - pytest: `testpaths = ["tests"]`, markers `integration`, `e2e`
- [ ] **Step 3:** Run `uv sync`, then `uv run pytest tests/unit -v`. Expected: 1 failure (ImportError or assertion).
- [ ] **Step 4:** Create `src/telemetry/__init__.py` with `__version__ = "0.0.0"`.
- [ ] **Step 5:** Create the `Makefile` targets as `uv run ...` wrappers. Write `.gitignore`: `.venv/`, `__pycache__/`, `.mypy_cache/`, `.ruff_cache/`, `.pytest_cache/`, `.env`, `.env.*` but not `!.env.example`, `data/`, `dbt/target/`, `dbt/logs/`, `metastore_db/`, `spark-warehouse/`.
- [ ] **Step 6:** Write `.pre-commit-config.yaml` using only `repo: local` hooks (`uv run ruff format`, `uv run ruff check`, `uv run mypy`). Remote hook repos are not used, to avoid running unpinned third-party code.
- [ ] **Step 7:** Run `make check` and `uv run pre-commit run --all-files`. Expected: all pass, 1 test passed.
- [ ] **Step 8:** Commit `chore: add uv project skeleton and local quality gate`.

### Task 2: Bash guard hook (blocks forbidden git/gh actions)

**Files:**
- Create: `.claude/hooks/guard_bash.py`, `tests/unit/hooks/test_guard_bash.py`, `tests/unit/hooks/conftest.py` (loads the hook module from its path with `importlib.util.spec_from_file_location`, because `.claude` is not a package)

**Interfaces:**
- Produces:
  - `evaluate(command: str, current_branch: str | None) -> str | None`: returns a human-readable block reason, or `None` to allow.
  - `current_branch(cwd: Path) -> str | None`: `None` when not in a repo or on a detached HEAD.
  - `main() -> int`: reads the hook JSON from stdin (`tool_input.command`, `cwd`); exit 2 with the reason on stderr when blocked, 0 otherwise.

- [ ] **Step 1:** Write the parametrized test `test_evaluate` with `(command, branch, blocked: bool)`:
  - blocked: `git commit -m x` on main; `git commit --no-verify -m x` on `feat/a`; `git push origin main` on `feat/a`; `git push origin HEAD:main` on `feat/a`; `git push` on main; `git push -f origin feat/a:main`; `gh pr merge 1` on `feat/a`; `cd sub && git commit -m x` on main; `ls; git push origin main` on `feat/a`; `bash -c "git commit -m x"` on main.
  - allowed: `git commit -m x` on `feat/a`; `git push -u origin feat/main-menu` on `feat/main-menu`; `git log main..HEAD` on main; `git diff main` on `feat/a`; `git commit -m x` with branch `None`; `echo hello` on main.
- [ ] **Step 2:** Write `test_reason_mentions_rule`. The reason for the `--no-verify` case contains `"--no-verify"`, and the reason for a push to main contains `"branch protection"`.
- [ ] **Step 3:** Write `test_current_branch_outside_repo_is_none(tmp_path)` and `test_main_blocks_with_exit_2(monkeypatch, capsys)`. The latter feeds stdin JSON `{"tool_input":{"command":"gh pr merge 1"},"cwd":"."}` and asserts the return value is `2` and the reason is on stderr.
- [ ] **Step 4:** Run `uv run pytest tests/unit/hooks -v`. Expected: all FAIL (module missing).
- [ ] **Step 5:** Implement `guard_bash.py`:
  - Split the command into segments on `&&`, `||`, `;`, `|` and newline.
  - Unwrap `bash -c`/`sh -c` string arguments recursively.
  - Tokenize each segment with `shlex`.
  - Rules:
    - `git commit` while the branch is `main`
    - any `git commit`/`git push` with `--no-verify`
    - `git push` where a refspec destination equals `main` (`main`, `X:main`, `+X:main`), or a bare `git push` while on `main`
    - `gh pr merge`
  - On `shlex` failure, check the raw text with the same rules (fail closed on these rules only).
- [ ] **Step 6:** Run `uv run pytest tests/unit/hooks -v` then `make check`. Expected: all pass, mypy strict clean.
- [ ] **Step 7:** Commit `feat(guardrails): add tested bash guard hook`.

### Task 3: Post-edit quality hook and Claude Code settings

**Files:**
- Create: `.claude/hooks/post_edit_quality.py`, `tests/unit/hooks/test_post_edit_quality.py`, `.claude/settings.json`

**Interfaces:**
- Produces:
  - `commands_for(path: Path, repo_root: Path) -> list[list[str]]`: empty unless `path` is an existing `.py` file under `repo_root`. Otherwise returns `[["uv","run","ruff","format",p], ["uv","run","ruff","check",p], ["uv","run","mypy",p]]`.
  - `main() -> int`: reads `tool_input.file_path` from stdin JSON and runs the commands with a 60 s timeout each. It returns 2 with the combined output on stderr if any command fails (Claude sees it and must fix it). It returns 1 with `"post-edit hook: uv not found; run `make install`"` when `uv` is missing or a command times out. It returns 0 otherwise.

- [ ] **Step 1:** Write the tests:
  - `test_commands_for_python_file(tmp_path)`: three commands, in order.
  - `test_commands_for_non_python_is_empty`
  - `test_commands_for_missing_file_is_empty`
  - `test_commands_for_outside_repo_is_empty`
  - `test_main_missing_uv_returns_1(monkeypatch)`: monkeypatch `shutil.which` to return `None`.
  - `test_main_failing_command_returns_2(monkeypatch)`: monkeypatch `subprocess.run` to return returncode 1.
- [ ] **Step 2:** Run them. Expected: FAIL (module missing).
- [ ] **Step 3:** Implement `post_edit_quality.py` as specified. `repo_root` comes from the `CLAUDE_PROJECT_DIR` env var, falling back to the stdin `cwd`.
- [ ] **Step 4:** Run `uv run pytest tests/unit -v` and `make check`. Expected: pass.
- [ ] **Step 5:** Write `.claude/settings.json`:
  - `permissions.deny`: `Bash(gh pr merge:*)`, `Read(./.env)`, `Read(./.env.*)`, `Bash(git push origin main:*)`, `Bash(git push --force:*)`
  - `permissions.ask`: `Bash(docker compose down -v:*)`, `Bash(rm -rf:*)`, `Bash(gh api -X PUT:*)`, `Bash(gh api --method PUT:*)`
  - `hooks.PreToolUse`: matcher `Bash` → `python3 "$CLAUDE_PROJECT_DIR/.claude/hooks/guard_bash.py"`
  - `hooks.PostToolUse`: matcher `Edit|Write` → `python3 "$CLAUDE_PROJECT_DIR/.claude/hooks/post_edit_quality.py"`
- [ ] **Step 6:** Live check in a fresh Claude Code session: on a scratch branch, ask the agent to run `git commit --allow-empty -m test --no-verify`. Expected: blocked, with the hook's reason shown. Keep the transcript excerpt; it becomes the first evidence row when `interventions.md` is created in Task 5.
- [ ] **Step 7:** Commit `feat(guardrails): add post-edit quality hook and Claude Code settings`.

### Task 4: GitHub Actions CI (`fast` check)

**Files:**
- Create: `.github/workflows/ci.yml`

**Interfaces:**
- Produces: a workflow `CI` on `pull_request` and `push` to `main`, with job id and name `fast`. This is the status-check name branch protection requires.

- [ ] **Step 1:** Write `ci.yml`:
  - `permissions: contents: read`
  - `concurrency` cancels stale runs on the same ref
  - steps: `actions/checkout`, `astral-sh/setup-uv` (both pinned to full commit SHAs, with the version in a trailing comment), `uv sync --frozen`, `uv lock --check`, `make check`
- [ ] **Step 2:** Run locally `uv lock --check && make check`. Expected: pass.
- [ ] **Step 3:** Commit `ci: add fast quality check workflow`.

### Task 5: Project instructions, docs and evidence log

**Files:**
- Create: `CLAUDE.md`, `README.md`, `docs/adr/README.md`, `docs/adr/template.md`, `docs/adr/0001-record-architecture-decisions.md`, `docs/agentic-log/README.md`, `docs/agentic-log/interventions.md`, `docs/agentic-log/time.md`, `.github/PULL_REQUEST_TEMPLATE.md`, `.github/ISSUE_TEMPLATE/feature.md`, `.github/ISSUE_TEMPLATE/bug.md`
- Modify: `docs/superpowers/specs/2026-11-28-platform-design.md` (the required-checks line, per "Spec deviation")

- [ ] **Step 1:** Write `CLAUDE.md` (≤ 120 lines):
  - roles (Lead/agent)
  - autonomy boundaries, copied from spec §7
  - Lead checkpoints the agent must never do
  - commands (`make check` etc.)
  - TDD expectation
  - "never weaken a gate; if a gate is wrong, propose the change in a PR"
  - verified-vs-assumed labelling in PR text
  - the approved dependency list
  - where ADRs, specs, plans and the log live
  - model routing: always pass `model` explicitly on subagent dispatch; policy lives in `docs/agentic-log/model-routing.md`
- [ ] **Step 2:** Write `README.md`: one-paragraph purpose, status (M0), dev setup (`uv`, `make install`, `make check`), workflow summary, links to the spec, ADRs and log. Make no claims about features that don't exist yet.
- [ ] **Step 3:** Write the ADR template (Status, Context, Decision, Alternatives, Consequences, Verification) and ADR-0001 (adopt ADRs, Lightweight Nygard format, numbering, superseding rule), plus the index.
- [ ] **Step 4:** Write the agentic log:
  - `interventions.md` table columns: Date, Agent action, Issue, Caught by (hook/CI/test/AI review/Lead/builder check), Resolution. Seed it with this session's real catches:
    - single-writer wording was too narrow
    - "CI uses the same image" was wrong across arm64/amd64
    - "1 approval" was impossible under a single account
    - the hook deny rule could be bypassed with `HEAD:main`
  - `time.md` columns: Date, Session, Lead active min, Agent exec min, Notes. The Lead fills in the active minutes; the agent fills in the rest from session data.
  - `model-routing.md`: the routing policy (copied from this plan's "Model routing" section) and a dispatch table (Date, Task, Role, Model, Tokens, Tool uses, Duration, Outcome, Escalated? and why). Seed it with the dispatches made so far, including the Opus builder-check reviewer from brainstorming (~26k tokens, 47 s).
- [ ] **Step 5:** Write the PR template (Summary, Linked issue, Review depth deep|skim + why, Verification evidence, New dependencies, Verified vs assumed, Agentic-log entry) and the issue templates. Edit the spec's required-checks line.
- [ ] **Step 6:** Run `make check`. Expected: pass (markdown is not linted in M0).
- [ ] **Step 7:** Commit `docs: add CLAUDE.md, README, ADR-0001, agentic log and GitHub templates`.

### Task 6: Open M0 PR, protect `main`, Lead verification

- [ ] **Step 1:** Push `chore/m0-foundations`, then open the PR with the template filled in and review depth **deep** (guardrails are load-bearing). Expected: `fast` check green.
- [ ] **Step 2:** Run superpowers:requesting-code-review on the branch, fix findings, and log each finding in `interventions.md`.
- [ ] **Step 3: [LEAD APPROVAL]** Apply branch protection to `main`:
  `gh api -X PUT repos/jose-luis-estrada/agentic-gaming-telemetry-platform/branches/main/protection` with:
  - `required_status_checks {strict: true, contexts: ["fast"]}`
  - `enforce_admins: true`
  - `required_pull_request_reviews {required_approving_review_count: 0}`
  - `restrictions: null`
  - `allow_force_pushes: false`
  - `allow_deletions: false`

  Verify with `gh api .../branches/main/protection --jq '.required_status_checks.contexts'` → `["fast"]`.
- [ ] **Step 4: Lead drill (Lead runs this, ~5 min):** `git switch main && git commit --allow-empty -m drill && git push origin main`. Expected: the push is rejected by the remote ("protected branch"). Then `git reset --hard origin/main`. This proves the server-side guard independently of the hooks.
- [ ] **Step 5:** Lead reviews and merges PR #1 (spec + this plan), then the M0 PR. **M0 done when:** both are merged, `fast` is green on `main`, the drill was rejected, and the hook block is logged.

### Task 7: Stack version spike (throwaway) → ADR-0002

Spike rules: branch `spike/stack-versions`, never merged, minimal or no tests. Only the ADR is kept.
**[LEAD APPROVAL]** before the first image pull or jar download. List the images (`chrislusf/seaweedfs:<tag>`, `eclipse-temurin:17-jre`, Python/uv base) and the jar coordinates in the request. Requires Docker Desktop running, with memory set to 8 GB.

- [ ] **Step 1:** Build a candidate `docker/pipeline.Dockerfile`:
  - temurin 17 + Python 3.12 + uv
  - Spark 3.5.x via pyspark, delta-spark 3.3.x
  - `hadoop-aws:3.3.4` + matching `aws-java-sdk-bundle` jars downloaded at build time with SHA-1 verification against Maven Central
  - `spark-defaults.conf` with the Delta extensions/catalog and s3a endpoint `http://seaweedfs:8333`, path-style access, credentials from env
- [ ] **Step 2:** Write `compose.yaml` with `seaweedfs` (`weed server -s3`, healthcheck on the S3 port, named volume) and `pipeline`. Expected: `docker compose up -d` gives both services healthy on arm64.
- [ ] **Step 3:** Write a script that writes a 1k-row Delta table to `s3a://lake/spike/t`, reads it back, and runs `MERGE` and `DESCRIBE HISTORY`. Expected: counts match, history shows 2 versions.
- [ ] **Step 4:** Write a dbt project with `method: session` and one incremental model (`file_format: delta`, `incremental_strategy: merge`) over the table, registered in an embedded Derby metastore on a volume. Run `dbt build` twice. Expected: both succeed, the second is incremental, and the table is visible from a *separate* PySpark process (proves the shared catalog).
- [ ] **Step 5:** Record peak container memory (`docker stats`) during step 4.
- [ ] **Step 6:** Only if steps 1–4 pass on 3.5: retry with Spark 4.0 / Delta 4.0 (≤ 1 h timebox). Record whatever happens.
- [ ] **Step 7:** Write `docs/adr/0002-stack-versions.md`:
  - exact versions and image tags
  - what worked and what failed, with the error text
  - memory observed
  - decision
  - known limitations (dbt session mode is dev-only; Derby is single-process)

  Commit it on branch `docs/adr-0002` and open a PR (review depth **deep**). Log the time and any agent mistakes.
- [ ] **Step 8:** Hand off: the Lead approves ADR-0002, then the M1 plan is written against those exact versions.
