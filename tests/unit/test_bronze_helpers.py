"""Bronze ingest helpers that need no Spark session (plan Task 5)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyarrow import fs
from pyspark.sql import types as T

from telemetry.contracts import load_contract
from telemetry.ingestion.bronze import (
    ClockNotAdvanced,
    LandingIncomplete,
    landing_files,
    require_later_clock,
    require_manifest,
    spark_schema,
)

SOURCES = Path(__file__).parents[2] / "config" / "sources"


def _landing(tmp_path: Path) -> Path:
    root = tmp_path / "landing"
    for rel in (
        "player_events/event_date=2026-01-02/p1-20260102T0000.parquet",
        "player_events/event_date=2026-01-01/p2-20260101T0000.parquet",
        "player_events/event_date=2026-01-01/p1-20260101T0000.parquet",
        "player_events/event_date=2026-01-01/_tmp.crc",
        "purchases/event_date=2026-01-01/p1-20260101T0000.parquet",
    ):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_bytes(b"x")
    return root


def test_landing_files_lists_only_this_sources_parquet_sorted(tmp_path: Path) -> None:
    root = _landing(tmp_path)
    files = landing_files(fs.LocalFileSystem(), str(root), "player_events")
    assert files == [
        f"{root}/player_events/event_date=2026-01-01/p1-20260101T0000.parquet",
        f"{root}/player_events/event_date=2026-01-01/p2-20260101T0000.parquet",
        f"{root}/player_events/event_date=2026-01-02/p1-20260102T0000.parquet",
    ]


def test_landing_without_source_directory_has_no_files(tmp_path: Path) -> None:
    root = _landing(tmp_path)
    assert landing_files(fs.LocalFileSystem(), str(root), "refunds") == []


def test_landing_without_manifest_is_refused(tmp_path: Path) -> None:
    root = _landing(tmp_path)
    with pytest.raises(LandingIncomplete, match=r"no _manifest\.json in .*landing"):
        require_manifest(fs.LocalFileSystem(), str(root))
    (root / "_manifest.json").write_text("{}")
    require_manifest(fs.LocalFileSystem(), str(root))


def test_spark_schema_follows_the_contract_and_keeps_nulls() -> None:
    contract = load_contract(SOURCES / "player_events.yaml")
    schema = spark_schema(contract)
    assert [f.name for f in schema] == [c.name for c in contract.columns] + ["event_date"]
    assert schema["game_id"].dataType == T.IntegerType()
    assert schema["source_sequence_number"].dataType == T.LongType()
    assert schema["event_timestamp"].dataType == T.TimestampType()
    assert schema["event_date"].dataType == T.DateType()
    assert all(f.nullable for f in schema)  # Bronze keeps every landed row, nulls included


T1 = datetime(2026, 12, 8, 12, tzinfo=UTC)


@pytest.mark.parametrize(
    ("now", "ok"),
    [(T1 - timedelta(microseconds=1), False), (T1, False), (T1 + timedelta(microseconds=1), True)],
    ids=["earlier", "equal", "later"],
)
def test_clock_guard_needs_a_time_later_than_every_bronze_row(now: datetime, ok: bool) -> None:
    if ok:
        require_later_clock(now, T1)
    else:
        with pytest.raises(ClockNotAdvanced, match=r"not later than .*_ingested_at"):
            require_later_clock(now, T1)


def test_clock_guard_passes_on_an_empty_bronze_table() -> None:
    require_later_clock(T1, None)
