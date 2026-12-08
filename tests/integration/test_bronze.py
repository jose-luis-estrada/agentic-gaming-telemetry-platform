"""Bronze ingest and quality gate on SeaweedFS (plan Task 5, Review Focus 2, decision D3)."""

import os
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from bronze_steps import run_steps
from pyspark.sql import SparkSession

from telemetry.contracts import load_contract
from telemetry.environment import load_environment, s3_filesystem
from telemetry.generator import generate
from telemetry.generator.profiles import load_profile
from telemetry.generator.writer import FileSystemWriter
from telemetry.ingestion.bronze import LandingIncomplete, ingest, landing_files, spark_schema

SOURCES = Path(__file__).parents[2] / "config" / "sources"


def _run(lake_uri: str, steps: list[str]) -> dict[str, dict[str, Any]]:
    tag = uuid.uuid4().hex[:8]
    cfg = {
        "lake_uri": lake_uri,
        "bronze": f"it_bronze_{tag}",
        "quarantine": f"it_quarantine_{tag}",
        "steps": steps,
    }
    return run_steps(cfg)


@pytest.fixture(scope="module")
def tiny_lake() -> tuple[str, int, int]:
    """A generated tiny landing; returns (lake_uri, player_events files, purchases files)."""
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    generate(load_profile("tiny"), FileSystemWriter(s3, f"{lake}/landing"))
    pe = len(landing_files(s3, f"{lake}/landing", "player_events"))
    pu = len(landing_files(s3, f"{lake}/landing", "purchases"))
    return f"s3a://{lake}", pe, pu


def test_tiny_bronze_keeps_every_row_and_quarantines_the_seeded_rejects(
    tiny_lake: tuple[str, int, int],
) -> None:
    lake, pe_files, pu_files = tiny_lake
    r = _run(
        lake,
        [
            "ingest:player_events",
            "ingest:purchases",
            "ingest:player_events",
            "gate:player_events",
            "gate:purchases",
            "gate:player_events",
            "stats:player_events",
            "stats:purchases",
        ],
    )
    assert r["ingest:player_events"] == {
        "step": "ingest:player_events",
        "files_new": pe_files,
        "rows_appended": 50_500,
    }
    assert r["ingest:purchases"]["rows_appended"] == 3_500
    assert r["ingest:purchases"]["files_new"] == pu_files
    assert r["ingest:player_events#2"]["files_new"] == 0  # second ingest appends nothing
    assert r["ingest:player_events#2"]["rows_appended"] == 0
    assert (r["gate:player_events"]["checked"], r["gate:player_events"]["rejected"]) == (50_500, 10)
    assert r["gate:player_events#2"]["rejected"] == 0  # gate twice: quarantine unchanged
    assert r["gate:purchases"]["rejected"] == 0

    pe = r["stats:player_events"]
    assert pe["bronze_rows"] == pe["bronze_keys"] == 50_500  # (file, row) unique, nothing lost
    assert pe["bronze_files"] == pe_files and pe["bronze_min_row"] == 0
    assert sum(pe["bronze_by_date"].values()) == 50_500
    assert pe["quarantine_rows"] == pe["quarantine_keys"] == 10
    assert pe["rules"] == {"not_null_event_timestamp": 10}
    assert pe["clean_rows"] + pe["quarantine_rows"] == pe["bronze_rows"]
    pu = r["stats:purchases"]
    assert (pu["bronze_rows"], pu["quarantine_rows"], pu["clean_rows"]) == (3_500, 0, 3_500)


def test_rerun_after_a_kill_between_bronze_and_gate_completes_quarantine(
    tiny_lake: tuple[str, int, int],
) -> None:
    lake = tiny_lake[0]
    tag = uuid.uuid4().hex[:8]
    cfg: dict[str, object] = {
        "lake_uri": lake,
        "bronze": f"it_bronze_{tag}",
        "quarantine": f"it_quarantine_{tag}",
    }
    # Run 1 ends right after the Bronze commit: its process exits before the gate.
    first = run_steps({**cfg, "steps": ["ingest:player_events", "stats:player_events"]})
    rerun = run_steps(
        {**cfg, "steps": ["ingest:player_events", "gate:player_events", "stats:player_events"]}
    )
    before, after = first["stats:player_events"], rerun["stats:player_events"]
    assert before["quarantine_rows"] == 0
    assert rerun["ingest:player_events"]["rows_appended"] == 0
    assert after["quarantine_rows"] == 10
    assert (after["bronze_rows"], after["bronze_versions"]) == (
        before["bronze_rows"],
        before["bronze_versions"],  # Bronze untouched by the rerun
    )


def _write(s3: Any, path: str, rows: list[dict[str, object]]) -> None:
    contract = load_contract(SOURCES / "player_events.yaml")
    types = {
        "string": pa.string(),
        "int": pa.int32(),
        "long": pa.int64(),
        "double": pa.float64(),
        "timestamp": pa.timestamp("us", tz="UTC"),
    }
    schema = pa.schema([pa.field(c.name, types[c.type]) for c in contract.columns])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, filesystem=s3)


def test_rejects_are_matched_per_row_never_per_business_key() -> None:
    """D3: two copies of one event_id, one invalid: only that copy is quarantined."""
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    ts = datetime(2026, 1, 1, 12, tzinfo=UTC)

    def ev(
        event_id: str, event_ts: datetime | None, ingest_ts: datetime | None
    ) -> dict[str, object]:
        return {
            "event_id": event_id,
            "player_id": "pl1",
            "game_id": 1,
            "event_type": "x",
            "event_timestamp": event_ts,
            "ingestion_timestamp": ingest_ts,
            "producer_id": 1,
            "source_sequence_number": 1,
            "metadata": "{}",
            "stack_trace": None,
        }

    day = f"{lake}/landing/player_events/event_date=2026-01-01"
    _write(
        s3,
        f"{day}/a.parquet",
        [ev("e1", ts, ts), ev("e2", None, ts), ev("e3", ts, None), ev("e4", None, None)],
    )
    _write(s3, f"{day}/b.parquet", [ev("e1", None, ts)])
    with s3.open_output_stream(f"{lake}/landing/_manifest.json") as f:
        f.write(b"{}")

    r = _run(f"s3a://{lake}", ["ingest:player_events", "gate:player_events", "stats:player_events"])
    stats = r["stats:player_events"]
    assert stats["bronze_rows"] == 5
    assert stats["rejects"] == [
        ["a.parquet", 1, "not_null_event_timestamp", "e2"],
        ["a.parquet", 2, "not_null_ingestion_timestamp", "e3"],
        ["a.parquet", 3, "not_null_event_timestamp,not_null_ingestion_timestamp", "e4"],
        ["b.parquet", 0, "not_null_event_timestamp", "e1"],  # the valid e1 in a.parquet stays clean
    ]
    assert stats["clean_rows"] == 1


def test_landing_without_manifest_is_refused(spark: SparkSession) -> None:
    lake = f"lake/_it/{uuid.uuid4().hex}"
    envt = load_environment("local", os.environ)
    s3 = s3_filesystem(envt)
    _write(s3, f"{lake}/landing/player_events/event_date=2026-01-01/a.parquet", [])
    contract = load_contract(SOURCES / "player_events.yaml")
    assert spark_schema(contract)  # the session is never touched: refused before any read
    with pytest.raises(LandingIncomplete, match=r"no _manifest\.json"):
        ingest(spark, contract, envt.model_copy(update={"lake_uri": f"s3a://{lake}"}), "r")


def test_incremental_ingest_and_gate_add_only_the_new_file_and_its_rejects() -> None:
    """A new landing file after a complete run: ingested alone; its rejects are inserted even
    when they share a _source_row or an event_id with existing rejects (D3 row identity)."""
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    ts = datetime(2026, 1, 1, 12, tzinfo=UTC)

    def ev(event_id: str, event_ts: datetime | None) -> dict[str, object]:
        return {
            "event_id": event_id,
            "player_id": "pl1",
            "game_id": 1,
            "event_type": "x",
            "event_timestamp": event_ts,
            "ingestion_timestamp": ts,
            "producer_id": 1,
            "source_sequence_number": 1,
            "metadata": "{}",
            "stack_trace": None,
        }

    day = f"{lake}/landing/player_events/event_date=2026-01-01"
    _write(s3, f"{day}/a.parquet", [ev("e1", None), ev("e2", None), ev("e3", ts)])
    with s3.open_output_stream(f"{lake}/landing/_manifest.json") as f:
        f.write(b"{}")
    tag = uuid.uuid4().hex[:8]
    cfg = {
        "lake_uri": f"s3a://{lake}",
        "bronze": f"it_bronze_{tag}",
        "quarantine": f"it_quarantine_{tag}",
    }
    first = run_steps({**cfg, "steps": ["ingest:player_events", "gate:player_events"]})
    assert first["gate:player_events"]["rejected"] == 2  # a:0 (e1), a:1 (e2)

    # c.parquet: row 0 is another invalid copy of e1 (same event_id as quarantined a:0),
    # row 1 is invalid e5 (same _source_row as quarantined a:1), row 2 is clean.
    _write(s3, f"{day}/c.parquet", [ev("e1", None), ev("e5", None), ev("e6", ts)])
    second = run_steps(
        {
            **cfg,
            "steps": [
                "ingest:player_events",
                "gate:player_events",
                "gate:player_events",
                "stats:player_events",
            ],
        }
    )
    assert second["ingest:player_events"]["files_new"] == 1
    assert second["ingest:player_events"]["rows_appended"] == 3
    assert second["gate:player_events"]["rejected"] == 2
    assert second["gate:player_events#2"]["rejected"] == 0
    stats = second["stats:player_events"]
    assert stats["bronze_rows"] == stats["bronze_keys"] == 6
    assert [r[:2] + r[3:] for r in stats["rejects"]] == [
        ["a.parquet", 0, "e1"],
        ["a.parquet", 1, "e2"],
        ["c.parquet", 0, "e1"],
        ["c.parquet", 1, "e5"],
    ]


def test_ingest_refuses_an_equal_or_earlier_clock_before_writing() -> None:
    """Bronze clock guard: _ingested_at must rise across runs (Silver watermark, ADR-0005)."""
    lake = f"lake/_it/{uuid.uuid4().hex}"
    s3 = s3_filesystem(load_environment("local", os.environ))
    ts = datetime(2026, 1, 1, 12, tzinfo=UTC)
    row = {
        "event_id": "e1",
        "player_id": "pl1",
        "game_id": 1,
        "event_type": "x",
        "event_timestamp": ts,
        "ingestion_timestamp": ts,
        "producer_id": 1,
        "source_sequence_number": 1,
        "metadata": "{}",
        "stack_trace": None,
    }
    day = f"{lake}/landing/player_events/event_date=2026-01-01"
    _write(s3, f"{day}/a.parquet", [row])
    with s3.open_output_stream(f"{lake}/landing/_manifest.json") as f:
        f.write(b"{}")
    tag = uuid.uuid4().hex[:8]
    cfg = {
        "lake_uri": f"s3a://{lake}",
        "bronze": f"it_bronze_{tag}",
        "quarantine": f"it_quarantine_{tag}",
    }
    t1 = "2026-12-08T12:00:00+00:00"
    first = run_steps({**cfg, "steps": [f"ingest:player_events@{t1}", "stats:player_events"]})
    assert first[f"ingest:player_events@{t1}"]["rows_appended"] == 1

    _write(s3, f"{day}/b.parquet", [{**row, "event_id": "e2"}])
    earlier, later = "2026-12-08T11:59:59.999999+00:00", "2026-12-08T12:00:00.000001+00:00"
    r = run_steps(
        {
            **cfg,
            "steps": [
                f"ingest:player_events@{t1}",
                f"ingest:player_events@{earlier}",
                "stats:player_events",
                f"ingest:player_events@{later}",
                "stats:player_events",
            ],
        }
    )
    for at in (t1, earlier):  # equal, earlier: explicit failure, nothing written
        assert (
            "not later than the latest Bronze _ingested_at"
            in r[f"ingest:player_events@{at}"]["error"]
        )
    refused = r["stats:player_events"]
    before = first["stats:player_events"]
    assert (refused["bronze_rows"], refused["bronze_versions"]) == (1, before["bronze_versions"])
    assert r[f"ingest:player_events@{later}"] == {
        "step": f"ingest:player_events@{later}",
        "files_new": 1,
        "rows_appended": 1,
    }
    assert r["stats:player_events#2"]["bronze_rows"] == 2
