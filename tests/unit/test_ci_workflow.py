"""CI workflow contract (plan Task 9): jobs, pinning, permissions, timeouts, teardown."""

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

WORKFLOW = Path(__file__).parents[2] / ".github" / "workflows" / "ci.yml"
SHA_PIN = re.compile(r"^[\w.-]+/[\w.-]+(/[\w./-]+)?@[0-9a-f]{40}$")


def _workflow() -> dict[str, Any]:
    data = yaml.safe_load(WORKFLOW.read_text())
    assert isinstance(data, dict)
    return data


def _runs(job: dict[str, Any]) -> list[str]:
    return [str(step.get("run", "")) for step in job["steps"]]


def test_workflow_token_is_read_only() -> None:
    assert _workflow()["permissions"] == {"contents": "read"}


def test_every_job_has_a_timeout_and_runs_on_amd64_ubuntu() -> None:
    for name, job in _workflow()["jobs"].items():
        assert isinstance(job.get("timeout-minutes"), int), name
        assert job["runs-on"] == "ubuntu-latest", name  # GitHub-hosted, amd64


def test_every_action_is_pinned_by_commit_sha() -> None:
    for name, job in _workflow()["jobs"].items():
        for step in job["steps"]:
            if "uses" in step:
                assert SHA_PIN.match(step["uses"]), f"{name}: {step['uses']}"


def test_fast_job_is_unchanged_in_purpose() -> None:
    assert "make check" in _runs(_workflow()["jobs"]["fast"])


@pytest.mark.parametrize(
    ("job", "commands"),
    [
        # Stack on amd64, the integration suite (ADR-0002 checks included), then the tiny e2e
        # pipeline with reconcile.
        ("integration", ["make up", "make test-integration", "make test-e2e"]),
        # dbt build and tests on tiny, through the one supported pipeline entry point.
        ("dbt", ["make up", "make pipeline PROFILE=tiny"]),
    ],
)
def test_stack_jobs_run_their_checks_in_order(job: str, commands: list[str]) -> None:
    runs = _runs(_workflow()["jobs"][job])
    positions = [next(i for i, r in enumerate(runs) if c in r) for c in commands]
    assert positions == sorted(positions), runs


@pytest.mark.parametrize("job", ["integration", "dbt"])
def test_stack_jobs_always_tear_down_and_never_create_a_dotenv(job: str) -> None:
    steps = _workflow()["jobs"][job]["steps"]
    down = [s for s in steps if "make down" in str(s.get("run", ""))]
    assert down and down[-1].get("if") == "always()"
    # Decision D1: CI uses the .env.example fallback through ENV_FILE and never writes .env.
    writes_dotenv = re.compile(r"(>|cp\s.*|tee\s.*)\s*\.env\b(?!\.)")
    assert not any(writes_dotenv.search(r) for r in _runs({"steps": steps}))
