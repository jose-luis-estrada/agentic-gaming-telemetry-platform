"""Gold dbt models (plan Task 7 and Lead checkpoint 2, spec 5a, Review Focus 1, 3)."""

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
GOLD = ["player_daily", "revenue_daily", "late_after_close", "game_health_daily"]
COLS = {
    "player_daily": ["event_date", "player_id", "events"],
    "revenue_daily": ["event_date", "item_category", "purchases", "revenue_usd"],
    "late_after_close": ["event_date", "event_id", "dedup_group"],
    "game_health_daily": [
        "event_date",
        "game_id",
        "events",
        "active_players",
        "sessions_started",
        "sessions_ended",
        "matches_started",
        "matches_completed",
        "level_ups",
        "events_per_player",
        "sessions_per_player",
        "matches_per_player",
    ],
}
T0 = datetime(2026, 1, 1, 12, tzinfo=UTC)
H = timedelta(hours=1)
TYPES = {
    "string": pa.string(),
    "int": pa.int32(),
    "long": pa.int64(),
    "double": pa.float64(),
    "timestamp": pa.timestamp("us", tz="UTC"),
}


def _cfg(lake_uri: str) -> dict[str, Any]:
    prefix = f"it_{uuid.uuid4().hex[:8]}_"
    return {
        "lake_uri": lake_uri,
        "prefix": prefix,
        "bronze": f"{prefix}bronze",
        "quarantine": f"{prefix}quarantine",
        "silver": f"{prefix}silver",
        "gold": f"{prefix}gold",
        "gold_cols": COLS,
    }


def _build(cfg: dict[str, Any], tmp: Path) -> dict[str, dict[str, Any]]:
    """ingest + gate both sources, dbt build (Silver and Gold, with tests), Gold stats."""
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
            json.dumps({"db_prefix": cfg["prefix"]}),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout[-4000:]
    return run_steps({**cfg, "steps": [f"gold:{m}" for m in GOLD]})


def test_tiny_gold_splits_silver_at_the_horizon_and_reruns_unchanged(tmp_path: Path) -> None:
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    truth = generate(load_profile("tiny"), FileSystemWriter(s3, f"{lake}/landing"))
    cfg = _cfg(f"s3a://{lake}")
    first = _build(cfg, tmp_path)
    silver = truth.distinct_events + truth.out_of_window - truth.invalid_rows  # 49,992
    late = first["gold:late_after_close"]["rows"]
    assert late == truth.late_after_close == 496
    within = run_steps({**cfg, "steps": ["sum:player_daily.events"]})["sum:player_daily.events"]
    assert within["value"] + late == silver  # spec 9: Gold within-horizon + late_after_close
    revenue = run_steps({**cfg, "steps": ["sum:revenue_daily.purchases"]})
    assert revenue["sum:revenue_daily.purchases"]["value"] == truth.purchases_rows == 3_500

    again = _build(cfg, tmp_path)  # Review Focus 1: rerun is a no-op
    assert {m: again[f"gold:{m}"]["checksum"] for m in GOLD} == {
        m: first[f"gold:{m}"]["checksum"] for m in GOLD
    }
    assert {m: again[f"gold:{m}"]["files_by_date"] for m in GOLD} == {
        m: first[f"gold:{m}"]["files_by_date"] for m in GOLD
    }


def _write(s3: Any, path: str, source: str, rows: list[dict[str, object]]) -> None:
    contract = load_contract(SOURCES / f"{source}.yaml")
    schema = pa.schema([pa.field(c.name, TYPES[c.type]) for c in contract.columns])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, filesystem=s3)


def pu(purchase_id: str, day: int, price: float) -> dict[str, object]:
    return {
        "purchase_id": purchase_id,
        "player_id": "pl1",
        "item_id": "i1",
        "item_category": "booster",
        "currency": "EUR",
        "price_usd": price,
        "purchase_timestamp": T0 + timedelta(days=day),
    }


def ev(
    event_id: str,
    day: int,
    late: timedelta,
    event_type: str,
    player: str = "pl1",
    game: int = 1,
) -> dict[str, object]:
    ts = T0 + timedelta(days=day)
    return {
        "event_id": event_id,
        "player_id": player,
        "game_id": game,
        "event_type": event_type,
        "event_timestamp": ts,
        "ingestion_timestamp": ts + late,
        "producer_id": 1,
        "source_sequence_number": 1,
        "metadata": "{}",
        "stack_trace": None,
    }


def test_a_late_event_rewrites_only_its_own_partition(tmp_path: Path) -> None:
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    landing = f"{lake}/landing/player_events"
    # Event types per day (a, b on time; c late, so game_health_daily must not count it).
    types = [
        ("session_start", "match_start", "session_start"),
        ("match_end", "level_up", "match_start"),
        ("session_end", "level_up", "level_up"),
    ]
    for day, (ta, tb, tc) in enumerate(types):
        _write(
            s3,
            f"{landing}/event_date=2026-01-0{day + 1}/a.parquet",
            "player_events",
            [
                ev(f"e{day}a", day, 1 * H, ta),
                ev(f"e{day}b", day, 48 * H, tb),  # exactly at the horizon: accepted
                ev(f"e{day}c", day, 48 * H + timedelta(microseconds=1), tc),  # past it: late
            ],
        )
    purchases = f"{lake}/landing/purchases"
    _write(s3, f"{purchases}/event_date=2026-01-01/p.parquet", "purchases", [pu("pu1", 0, 2.5)])
    _write(s3, f"{purchases}/event_date=2026-01-03/p.parquet", "purchases", [pu("pu3", 2, 4.0)])
    with s3.open_output_stream(f"{lake}/landing/_manifest.json") as f:
        f.write(b"{}")
    cfg = _cfg(f"s3a://{lake}")
    first = _build(cfg, tmp_path)
    assert first["gold:player_daily"]["sample"] == [
        ["2026-01-01", "pl1", 2],
        ["2026-01-02", "pl1", 2],
        ["2026-01-03", "pl1", 2],
    ]
    # date, game, events, players, sessions started/ended, matches started/completed, level ups,
    # then events, sessions and matches per player.
    assert first["gold:game_health_daily"]["sample"] == [
        ["2026-01-01", 1, 2, 1, 1, 0, 1, 0, 0, 2.0, 1.0, 1.0],
        ["2026-01-02", 1, 2, 1, 0, 0, 0, 1, 1, 2.0, 0.0, 0.0],
        ["2026-01-03", 1, 2, 1, 0, 1, 0, 0, 1, 2.0, 0.0, 0.0],
    ]
    assert first["gold:late_after_close"]["sample"] == [
        ["2026-01-01", "e0c", 0],
        ["2026-01-02", "e1c", 0],
        ["2026-01-03", "e2c", 0],
    ]

    assert first["gold:revenue_daily"]["sample"] == [
        ["2026-01-01", "booster", 1, "2.50"],
        ["2026-01-03", "booster", 1, "4.00"],
    ]

    # A late event for 2026-01-02 arrives (60h late) with an on-time event of another player,
    # an on-time event of a second game, and a purchase for 2026-01-01.
    _write(s3, f"{purchases}/event_date=2026-01-01/q.parquet", "purchases", [pu("pu2", 0, 1.25)])
    _write(
        s3,
        f"{landing}/event_date=2026-01-02/b.parquet",
        "player_events",
        [
            ev("e1d", 1, 60 * H, "session_end"),
            ev("e1e", 1, 1 * H, "session_start", player="pl2"),
            ev("e1f", 1, 1 * H, "level_up", game=2),
        ],
    )
    second = _build(cfg, tmp_path)
    assert second["gold:player_daily"]["sample"] == [
        ["2026-01-01", "pl1", 2],
        ["2026-01-02", "pl1", 3],
        ["2026-01-02", "pl2", 1],
        ["2026-01-03", "pl1", 2],
    ]
    # 2026-01-02: e1e (pl2, on time) counts; e1d (60h late) does not. Ratios 3/2 and 1/2.
    # e1f (game 2) gets its own row: the grain is (event_date, game_id).
    assert second["gold:game_health_daily"]["sample"] == [
        ["2026-01-01", 1, 2, 1, 1, 0, 1, 0, 0, 2.0, 1.0, 1.0],
        ["2026-01-02", 1, 3, 2, 1, 0, 0, 1, 1, 1.5, 0.5, 0.0],
        ["2026-01-02", 2, 1, 1, 0, 0, 0, 0, 1, 1.0, 0.0, 0.0],
        ["2026-01-03", 1, 2, 1, 0, 1, 0, 0, 1, 2.0, 0.0, 0.0],
    ]
    assert ["2026-01-02", "e1d", 0] in second["gold:late_after_close"]["sample"]
    assert second["gold:revenue_daily"]["sample"] == [
        ["2026-01-01", "booster", 2, "3.75"],
        ["2026-01-03", "booster", 1, "4.00"],
    ]
    rewritten = {
        "player_daily": "2026-01-02",
        "late_after_close": "2026-01-02",
        "revenue_daily": "2026-01-01",
        "game_health_daily": "2026-01-02",
    }
    for model, date in rewritten.items():
        before = first[f"gold:{model}"]["files_by_date"]
        after = second[f"gold:{model}"]["files_by_date"]
        assert after[date] != before[date]  # rewritten
        assert {d: f for d, f in after.items() if d != date} == {
            d: f for d, f in before.items() if d != date
        }  # other partitions keep their files
