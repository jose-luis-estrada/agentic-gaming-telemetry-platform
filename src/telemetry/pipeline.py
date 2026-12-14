"""One-command pipeline: every stage in sequence, one writer at a time (plan Task 8, ADR-0008).

Each stage runs in its own process, so at most one Spark driver (JVM) touches the lake and the
embedded Derby metastore at a time (spec section 6). The order is fixed here, not in `make`:
both gates finish before `dbt build`, because a row quarantined after it reached Silver would
never be removed (ADR-0005). The first failing stage stops the run with its exit code.

The lock is advisory and local: it serializes `pipeline` runs inside one container. Stages
started by hand (`make shell`, `python -m telemetry.cli ingest`, `dbt build`) do not take it.
"""

import fcntl
import json
import logging
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple

DBT = Path(__file__).resolve().parents[2] / "dbt"
SOURCES = ("player_events", "purchases")
LOCK = Path("/metastore/pipeline.lock")  # the metastore volume: shared by every stage process
log = logging.getLogger("telemetry.pipeline")


class Stage(NamedTuple):
    name: str
    argv: list[str]


class WriterBusy(RuntimeError):
    """Another pipeline run holds the single-writer lock."""


def plan(
    profile: str, *, env: str, dbt_target: str, prefix: str | None, run_id: str
) -> list[Stage]:
    cli = [sys.executable, "-m", "telemetry.cli", "--env", env]
    if prefix:
        cli += ["--prefix", prefix]
    dbt_args = ["--project-dir", str(DBT), "--profiles-dir", str(DBT / "profiles")]
    dbt_args += ["--target", dbt_target]
    if prefix:
        dbt_args += ["--vars", json.dumps({"db_prefix": f"{prefix}_"})]
    run = ["--run-id", run_id]
    return [
        Stage("generate", [*cli, "generate", "--profile", profile]),
        *(Stage(f"ingest {s}", [*cli, "ingest", "--source", s, *run]) for s in SOURCES),
        *(Stage(f"gate {s}", [*cli, "gate", "--source", s, *run]) for s in SOURCES),
        Stage("dbt build", ["dbt", "build", *dbt_args]),
        Stage("dbt docs generate", ["dbt", "docs", "generate", *dbt_args]),
        Stage("reconcile", [*cli, "reconcile"]),
    ]


def run_subprocess(stage: Stage, pass_fds: tuple[int, ...] = ()) -> int:
    """Run one stage. Pass the lock's fd: the stage then holds the lock too, so killing only
    the orchestrator cannot admit a second writer while this stage still writes."""
    return subprocess.run(stage.argv, check=False, pass_fds=pass_fds).returncode


def run(stages: Sequence[Stage], runner: Callable[[Stage], int] = run_subprocess) -> int:
    """Run the stages in order; stop at the first non-zero exit code and return it."""
    for stage in stages:
        log.info("start %s", stage.name, extra={"stage": stage.name})
        started = time.monotonic()
        code = runner(stage)
        seconds = round(time.monotonic() - started, 1)
        fields = {"stage": stage.name, "exit_code": code, "seconds": seconds}
        extra = {"stage": stage.name, "fields": fields}
        if code != 0:
            log.error("%s failed (exit %d) after %.1f s", stage.name, code, seconds, extra=extra)
            return code
        log.info("%s done in %.1f s", stage.name, seconds, extra=extra)
    return 0


@contextmanager
def single_writer(lock: Path = LOCK) -> Iterator[int]:
    """Hold an exclusive, non-blocking flock for the whole run; yields the lock's fd.

    flock belongs to the open file, shared by every process the fd is passed to: the kernel
    releases it when the run and every stage holding the fd have exited, so a killed run
    leaves no stale lock, and an orphaned stage keeps it until it stops writing. No explicit
    unlock: LOCK_UN would release it for those stages too; closing drops only this reference.
    """
    with lock.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise WriterBusy(f"another pipeline run holds {lock}; wait for it to finish") from None
        yield handle.fileno()
