"""Silver dbt models on Bronze minus quarantine (plan Task 6, spec 5a, D3, Review Focus 1 and 3)."""

import json
import os
import subprocess
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from bronze_steps import run_steps

from telemetry.contracts import load_contract
from telemetry.environment import load_environment, s3_filesystem
from telemetry.generator import generate
from telemetry.generator.profiles import load_profile
from telemetry.generator.writer import FileSystemWriter

DBT = Path(__file__).parents[2] / "dbt"
SOURCES = Path(__file__).parents[2] / "config" / "sources"
T0 = datetime(2026, 1, 1, tzinfo=UTC)
H = timedelta(hours=1)
TYPES = {
    "string": pa.string(),
    "int": pa.int32(),
    "long": pa.int64(),
    "double": pa.float64(),
    "timestamp": pa.timestamp("us", tz="UTC"),
}


def _dbt_build(prefix: str, tmp: Path) -> None:
    """`dbt build` (models + tests) in its own process: the embedded Derby allows one."""
    proc = subprocess.run(
        [
            "dbt",
            "build",
            "--project-dir",
            str(DBT),
            "--profiles-dir",
            str(DBT / "profiles"),
            "--target-path",
            str(tmp / "target"),
            "--log-path",
            str(tmp / "logs"),
            "--vars",
            json.dumps({"db_prefix": prefix}),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout[-4000:]


def _cfg(lake_uri: str) -> dict[str, str]:
    prefix = f"it_{uuid.uuid4().hex[:8]}_"
    return {
        "lake_uri": lake_uri,
        "prefix": prefix,
        "bronze": f"{prefix}bronze",
        "quarantine": f"{prefix}quarantine",
        "silver": f"{prefix}silver",
    }


def _load(cfg: dict[str, str], tmp: Path) -> dict[str, dict[str, Any]]:
    """ingest + gate both sources, dbt build, then Silver stats."""
    run_steps(
        {
            **cfg,
            "steps": [
                "ingest:player_events",
                "ingest:purchases",
                "gate:player_events",
                "gate:purchases",
            ],
        }
    )
    _dbt_build(cfg["prefix"], tmp)
    return run_steps({**cfg, "steps": ["silver:player_events", "silver:purchases"]})


def _write(s3: Any, path: str, source: str, rows: list[dict[str, object]]) -> None:
    contract = load_contract(SOURCES / f"{source}.yaml")
    schema = pa.schema([pa.field(c.name, TYPES[c.type]) for c in contract.columns])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, filesystem=s3)


def ev(
    event_id: str,
    ingested: timedelta,
    producer: int | None = 1,
    seq: int = 1,
    event_ts: datetime | None = T0,
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "player_id": "pl1",
        "game_id": 1,
        "event_type": "x",
        "event_timestamp": event_ts,
        "ingestion_timestamp": T0 + ingested,
        "producer_id": producer,
        "source_sequence_number": seq,
        "metadata": "{}",
        "stack_trace": None,
    }


def test_tiny_silver_counts_and_rerun(tmp_path: Path) -> None:
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    truth = generate(load_profile("tiny"), FileSystemWriter(s3, f"{lake}/landing"))
    cfg = _cfg(f"s3a://{lake}")
    first = _load(cfg, tmp_path)
    pe, pu = first["silver:player_events"], first["silver:purchases"]
    # spec 5a: Silver = distinct + out-of-window - quarantined = 50,000 + 2 - 10
    assert truth.distinct_events + truth.out_of_window - truth.invalid_rows == 49_992
    assert pe["rows"] == pe["grain_keys"] == 49_992
    assert pu["rows"] == pu["grain_keys"] == 3_500

    _dbt_build(cfg["prefix"], tmp_path)  # Review Focus 1: a rerun changes nothing
    again = run_steps({**cfg, "steps": ["silver:player_events", "silver:purchases"]})
    assert again == first


def test_dedup_window_tie_break_and_quarantine(tmp_path: Path) -> None:
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    day = f"{lake}/landing/player_events/event_date=2026-01-01"
    _write(
        s3,
        f"{day}/a.parquet",
        "player_events",
        [
            ev("d1", 0 * H, producer=1, seq=5),  # a:0
            ev("d1", 1 * H, producer=2, seq=1),  # a:1  winner: max (producer, seq)
            ev("d2", 0 * H, producer=1, seq=7),  # a:2  identical copy, tie-break wins
            ev("w1", 0 * H),  # a:3  anchor
            ev("w1", 72 * H, seq=2),  # a:4  exactly 72h: inside the window
            ev("w2", 50 * H, seq=9),  # a:5  landed first, not the anchor
            ev("q1", 0 * H, producer=9, seq=9, event_ts=None),  # a:6  would win, but quarantined
            ev("q2", 0 * H, event_ts=None),  # a:7  only copy, quarantined
        ],
    )
    _write(
        s3,
        f"{day}/b.parquet",
        "player_events",
        [
            ev("d2", 0 * H, producer=1, seq=7),  # b:0  identical copy of a:2, loses
            ev("w1", 72 * H + timedelta(microseconds=1), seq=3),  # b:1  beyond: group 1
            ev("w1", 80 * H, seq=4),  # b:2  beyond: group 2
            ev("w2", 0 * H, seq=1),  # b:3  anchor of w2 (earliest ingestion)
            ev("w2", 100 * H, seq=2),  # b:4  100h after the anchor: group 1
            ev("q1", 1 * H, producer=1, seq=1),  # b:5  valid sibling reaches Silver (D3)
            ev("r1", 10 * H, seq=1),  # b:6  anchor until c:2 arrives
            ev("r1", 80 * H, seq=2),  # b:7  70h after b:6: in the window, wins
            ev("np", 0 * H, producer=None, seq=9),  # b:8  null producer loses (nulls last)
            ev("np", 1 * H, producer=1, seq=1),  # b:9  winner
        ],
    )
    _write(
        s3,
        f"{lake}/landing/purchases/event_date=2026-01-01/p.parquet",
        "purchases",
        [
            {
                "purchase_id": "pu1",
                "player_id": "pl1",
                "item_id": "i1",
                "item_category": "c",
                "currency": "USD",
                "price_usd": 1.0,
                "purchase_timestamp": T0,
            },
        ],
    )
    with s3.open_output_stream(f"{lake}/landing/_manifest.json") as f:
        f.write(b"{}")
    cfg = _cfg(f"s3a://{lake}")
    first = _load(cfg, tmp_path)
    assert first["silver:player_events"]["sample"] == [
        ["d1", 0, "a.parquet", 1],
        ["d2", 0, "a.parquet", 2],
        ["np", 0, "b.parquet", 9],
        ["q1", 0, "b.parquet", 5],
        ["r1", 0, "b.parquet", 7],
        ["w1", 0, "a.parquet", 4],
        ["w1", 1, "b.parquet", 1],
        ["w1", 2, "b.parquet", 2],
        ["w2", 0, "a.parquet", 5],
        ["w2", 1, "b.parquet", 4],
    ]

    # Incremental: a later file changes d1's winner, adds n1, and gives r1 an earlier copy that
    # lowers its anchor: b:7 (80h) falls out of the window into group 1 and the old group-0 row
    # is updated, not left stale. Other identities are untouched.
    _write(
        s3,
        f"{day}/c.parquet",
        "player_events",
        [
            ev("d1", 2 * H, producer=3, seq=1),  # c:0  new winner of d1
            ev("n1", 0 * H),  # c:1  new identity
            ev("r1", 0 * H, seq=0),  # c:2  new anchor of r1; loses to b:6
        ],
    )
    second = _load(cfg, tmp_path)
    sample = second["silver:player_events"]["sample"]
    assert [r for r in sample if r[0] in ("d1", "n1", "r1")] == [
        ["d1", 0, "c.parquet", 0],
        ["n1", 0, "c.parquet", 1],
        ["r1", 0, "b.parquet", 6],
        ["r1", 1, "b.parquet", 7],
    ]
    assert second["silver:player_events"]["rows"] == 12
    assert [r for r in sample if r[0] not in ("d1", "n1", "r1")] == [
        r for r in first["silver:player_events"]["sample"] if r[0] not in ("d1", "r1")
    ]
    _dbt_build(cfg["prefix"], tmp_path)
    assert (
        run_steps({**cfg, "steps": ["silver:player_events"]})["silver:player_events"]
        == (second["silver:player_events"])
    )
