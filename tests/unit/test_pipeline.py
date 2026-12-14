"""One-command pipeline: stage order, stop on failure, single writer (plan Task 8, Lead D2/D3)."""

import json
import logging
import subprocess
import sys
import time
from pathlib import Path

import pytest

from telemetry.pipeline import Stage, WriterBusy, plan, run, single_writer

ORDER = [
    "generate",
    "ingest player_events",
    "ingest purchases",
    "gate player_events",
    "gate purchases",
    "dbt build",
    "dbt docs generate",
    "reconcile",
]


def test_stages_run_in_the_spec_order() -> None:
    stages = plan("tiny", env="local", dbt_target="local", prefix=None, run_id="r1")
    assert [s.name for s in stages] == ORDER


def test_dbt_runs_only_after_both_gates() -> None:
    """ADR-0005: a row quarantined after it reached Silver would never be removed."""
    names = [s.name for s in plan("tiny", env="local", dbt_target="local", prefix=None, run_id="r")]
    assert max(names.index("gate player_events"), names.index("gate purchases")) < names.index(
        "dbt build"
    )


def test_cli_stages_share_one_run_id_and_the_environment() -> None:
    stages = plan("dev", env="local", dbt_target="local", prefix=None, run_id="r42")
    cli = [s.argv for s in stages if "telemetry.cli" in s.argv]
    assert len(cli) == 6
    assert all(a[a.index("--env") + 1] == "local" for a in cli)
    assert cli[0][-3:] == ["generate", "--profile", "dev"]
    for argv in cli[1:5]:
        assert argv[argv.index("--run-id") + 1] == "r42"
    assert all("--prefix" not in a and "--vars" not in a for s in stages for a in [s.argv])


def test_dbt_stages_use_the_environment_target() -> None:
    stages = plan("tiny", env="local", dbt_target="ci", prefix=None, run_id="r")
    for stage in stages[5:7]:
        assert stage.argv[0] == "dbt"
        assert stage.argv[stage.argv.index("--target") + 1] == "ci"


def test_a_prefix_isolates_every_stage() -> None:
    """Lead D5: a prefixed run reaches neither the canonical landing nor the canonical tables."""
    stages = plan("tiny", env="local", dbt_target="local", prefix="e2e_ab12", run_id="r")
    for stage in stages:
        if stage.argv[0] == "dbt":
            assert json.loads(stage.argv[stage.argv.index("--vars") + 1]) == {
                "db_prefix": "e2e_ab12_"
            }
        else:
            assert stage.argv[stage.argv.index("--prefix") + 1] == "e2e_ab12"


def _runner(codes: dict[str, int], seen: list[str]):  # type: ignore[no-untyped-def]
    def runner(stage: Stage) -> int:
        seen.append(stage.name)
        return codes.get(stage.name, 0)

    return runner


def test_a_failing_stage_stops_the_run_with_its_exit_code() -> None:
    seen: list[str] = []
    stages = plan("tiny", env="local", dbt_target="local", prefix=None, run_id="r")
    assert run(stages, _runner({"gate player_events": 3}, seen)) == 3
    assert seen == ORDER[:4]  # nothing after the failing gate, so dbt never runs


def test_a_clean_run_executes_every_stage_once() -> None:
    seen: list[str] = []
    stages = plan("tiny", env="local", dbt_target="local", prefix=None, run_id="r")
    assert run(stages, _runner({}, seen)) == 0
    assert seen == ORDER


def test_each_stage_is_logged_with_its_outcome(caplog: pytest.LogCaptureFixture) -> None:
    stages = plan("tiny", env="local", dbt_target="local", prefix=None, run_id="r")
    with caplog.at_level(logging.INFO, logger="telemetry.pipeline"):
        run(stages[:2], _runner({"ingest player_events": 1}, []))
    done = [r.fields for r in caplog.records if hasattr(r, "fields")]
    assert [(f["stage"], f["exit_code"]) for f in done] == [
        ("generate", 0),
        ("ingest player_events", 1),
    ]
    assert all(f["seconds"] >= 0 for f in done)


def test_the_lock_refuses_a_second_writer_in_the_same_process(tmp_path: Path) -> None:
    lock = tmp_path / "pipeline.lock"
    with single_writer(lock), pytest.raises(WriterBusy, match=str(lock)), single_writer(lock):
        pass
    with single_writer(lock):  # released on exit
        pass


HOLD = """
import sys, time
from pathlib import Path
from telemetry.pipeline import single_writer
with single_writer(Path(sys.argv[1])):
    print("held", flush=True)
    sys.stdin.read()
"""


def test_the_lock_refuses_a_writer_in_another_process(tmp_path: Path) -> None:
    lock = tmp_path / "pipeline.lock"
    holder = subprocess.Popen(
        [sys.executable, "-c", HOLD, str(lock)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
        with pytest.raises(WriterBusy, match="another pipeline run"), single_writer(lock):
            pass
    finally:
        holder.communicate("")  # closes stdin: the holder exits and its lock is released
    with single_writer(lock):
        pass


def test_the_lock_is_released_when_the_holder_is_killed(tmp_path: Path) -> None:
    """A run killed mid-write (Lead checkpoint 3) must not leave a stale lock behind."""
    lock = tmp_path / "pipeline.lock"
    holder = subprocess.Popen(
        [sys.executable, "-c", HOLD, str(lock)], stdin=subprocess.PIPE, stdout=subprocess.PIPE
    )
    assert holder.stdout is not None and holder.stdout.readline().strip() == b"held"
    holder.kill()
    holder.wait()
    with single_writer(lock):
        pass


ORPHAN = """
import os, sys
from pathlib import Path
from telemetry.pipeline import Stage, run_subprocess, single_writer
child = "import os, time; print(os.getpid(), flush=True); time.sleep(120)"
with single_writer(Path(sys.argv[1])) as fd:
    print("held", flush=True)
    run_subprocess(Stage("stage", [sys.executable, "-c", child]), pass_fds=(fd,))
"""


def test_a_running_stage_keeps_the_lock_after_the_pipeline_is_killed(tmp_path: Path) -> None:
    """Review PR #15 r1: killing only the orchestrator must not admit a second writer while its
    stage process still writes; the lock lives until that stage exits too."""
    import os
    import signal

    lock = tmp_path / "pipeline.lock"
    holder = subprocess.Popen(
        [sys.executable, "-c", ORPHAN, str(lock)], stdout=subprocess.PIPE, text=True
    )
    assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
    child = int(holder.stdout.readline())
    holder.kill()
    holder.wait()
    try:
        with pytest.raises(WriterBusy), single_writer(lock):
            pass
    finally:
        os.kill(child, signal.SIGKILL)
    for _ in range(100):  # the orphan is reaped by init; then the lock is free
        try:
            with single_writer(lock):
                return
        except WriterBusy:
            time.sleep(0.05)
    raise AssertionError("lock still held after the stage exited")


def test_leaving_the_lock_block_keeps_it_for_a_stage_still_holding_the_fd(tmp_path: Path) -> None:
    """Review PR #15 r2 (minor): an explicit unlock on the way out would release the lock for
    every process sharing it, admitting a second writer while a stage still writes."""
    lock = tmp_path / "pipeline.lock"
    with single_writer(lock) as fd:
        stage = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(120)"], pass_fds=(fd,)
        )
    try:
        with pytest.raises(WriterBusy), single_writer(lock):
            pass
    finally:
        stage.kill()
        stage.wait()
    with single_writer(lock):
        pass
