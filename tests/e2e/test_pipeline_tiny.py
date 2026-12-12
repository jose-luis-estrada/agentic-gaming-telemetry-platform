"""The whole pipeline on tiny, twice, under an isolated prefix (plan Task 8).

Runs inside the pipeline container (make test-e2e) after `make up`. Every run uses its own
`--prefix`, so the canonical landing and tables are never touched (Lead D5): the test proves
that by comparing their Delta versions and manifest before and after.
"""

import json
import os
import subprocess
import sys
import time
import uuid
from typing import Any

import pytest

from telemetry.environment import load_environment
from telemetry.generator import MANIFEST
from telemetry.generator.writer import landing_writer

pytestmark = pytest.mark.e2e

CLI = [sys.executable, "-m", "telemetry.cli"]
CANONICAL = [
    "bronze.player_events",
    "bronze.purchases",
    "quarantine.player_events",
    "quarantine.purchases",
    "silver.silver_player_events",
    "silver.silver_purchases",
    "gold.player_daily",
    "gold.revenue_daily",
    "gold.late_after_close",
    "gold.game_health_daily",
]
SNAPSHOT = """
import json, os, sys
from telemetry.environment import build_spark, load_environment
spark = build_spark(load_environment("local", os.environ), "e2e-canonical-snapshot")
spark.sparkContext.setLogLevel("ERROR")
out = {}
for table in sys.argv[1:]:
    if spark.catalog.tableExists(table):
        out[table] = spark.sql(f"describe history {table} limit 1").collect()[0]["version"]
spark.stop()
print("RESULT " + json.dumps(out))
"""


def _canonical() -> dict[str, Any]:
    """Latest Delta version of each canonical table that exists, plus the canonical manifest."""
    proc = subprocess.run(
        [sys.executable, "-c", SNAPSHOT, *CANONICAL], capture_output=True, text=True, check=True
    )
    line = next(x for x in proc.stdout.splitlines() if x.startswith("RESULT "))
    manifest = landing_writer(load_environment("local", os.environ)).read(MANIFEST)
    return {"versions": json.loads(line.removeprefix("RESULT ")), "manifest": manifest}


def _json_lines(text: str) -> list[dict[str, Any]]:
    out = []
    for line in text.splitlines():
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


def _checks(lines: list[dict[str, Any]]) -> dict[str, Any]:
    return {x["name"]: x for x in lines if x.get("stage") == "reconcile" and "ok" in x}


def _pipeline(prefix: str) -> list[str]:
    return [*CLI, "--prefix", prefix, "pipeline", "--profile", "tiny"]


def test_tiny_pipeline_reconciles_and_a_rerun_changes_nothing() -> None:
    before = _canonical()
    prefix = f"e2e_{uuid.uuid4().hex[:8]}"

    # First run, with a second writer attempted while it holds the lock (Lead D2).
    first = subprocess.Popen(
        _pipeline(prefix), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    assert first.stdout is not None
    output = []
    for line in first.stdout:
        output.append(line)
        if '"start generate"' in line:
            break
    rival = subprocess.run(
        _pipeline(f"{prefix}_rival"), capture_output=True, text=True, timeout=300, check=False
    )
    output.extend(first.stdout)
    assert first.wait() == 0, "".join(output)[-6000:]
    assert rival.returncode == 1
    assert "another pipeline run holds /metastore/pipeline.lock" in rival.stderr

    lines = _json_lines("".join(output))
    checks = _checks(lines)
    assert len(checks) == 14 and all(c["ok"] for c in checks.values()), checks
    stages = [x["stage"] for x in lines if "exit_code" in x]
    assert stages == [
        "generate",
        "ingest player_events",
        "ingest purchases",
        "gate player_events",
        "gate purchases",
        "dbt build",
        "dbt docs generate",
        "reconcile",
    ]
    assert checks["quarantine_player_events"]["actual"] == 10  # tiny seeds 10 invalid rows

    # The whole pipeline again: every stage is a no-op on row counts (Review Focus 1).
    rerun = subprocess.run(_pipeline(prefix), capture_output=True, text=True, check=False)
    assert rerun.returncode == 0, rerun.stderr[-6000:]
    again = _json_lines(rerun.stderr)
    assert {n: c["actual"] for n, c in _checks(again).items()} == {
        n: c["actual"] for n, c in checks.items()
    }
    messages = [x["message"] for x in again]
    assert any(m.startswith("landing already complete, skipped") for m in messages)
    assert sum("IngestResult(files_new=0, rows_appended=0)" in m for m in messages) == 2
    assert sum("rejected=0)" in m for m in messages) == 2

    assert _canonical() == before  # Lead D5: canonical landing and tables untouched


def test_unreachable_storage_fails_fast_naming_endpoint_and_bucket() -> None:
    """Review Focus 5 at pipeline level: wrong credentials stop the run before any stage."""
    env = {**os.environ, "AWS_SECRET_ACCESS_KEY": "wrong-secret"}
    started = time.monotonic()
    proc = subprocess.run(
        [*CLI, "--prefix", "e2e_badcreds", "pipeline", "--profile", "tiny"],
        capture_output=True,
        text=True,
        env=env,
        check=False,
        timeout=120,
    )
    assert proc.returncode != 0
    assert time.monotonic() - started < 60
    assert "seaweedfs:8333" in proc.stderr and "'lake'" in proc.stderr
    assert '"start generate"' not in proc.stderr
