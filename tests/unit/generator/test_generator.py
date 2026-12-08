"""Deterministic generator: landing files + ground truth (plan Task 4, Review Focus 4)."""

import json
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from telemetry.contracts import load_contract
from telemetry.generator import MANIFEST, GroundTruth, generate
from telemetry.generator.profiles import Profile, load_profile
from telemetry.generator.writer import MemoryWriter

SOURCES = Path(__file__).parents[3] / "config" / "sources"
WINDOW = timedelta(hours=72)
HOUR = timedelta(hours=1)
HORIZON = timedelta(hours=48)  # late horizon (spec 5a)


def _small() -> Profile:
    raw = load_profile("tiny").model_dump()
    return Profile.load_dict(
        {**raw, "rows": 6_000, "players": 200, "purchases_per_day": 50, "max_chunk_rows": 1_000},
        source="test",
    )


def _run(profile: Profile) -> tuple[MemoryWriter, GroundTruth]:
    out = MemoryWriter()
    return out, generate(profile, out)


def _rows(out: MemoryWriter, source: str) -> list[dict[str, object]]:
    rows = []
    for path, data in sorted(out.files.items()):
        if path.startswith(f"{source}/"):
            for r in pq.read_table(pa.BufferReader(data)).to_pylist():
                rows.append({**r, "_path": path})
    return rows


@pytest.fixture(scope="module")
def small() -> tuple[MemoryWriter, GroundTruth]:
    return _run(_small())


@pytest.fixture(scope="module")
def tiny() -> tuple[MemoryWriter, GroundTruth]:
    return _run(load_profile("tiny"))


def test_same_seed_gives_byte_identical_output(small: tuple[MemoryWriter, GroundTruth]) -> None:
    again, _ = _run(_small())
    assert again.files == small[0].files


def test_another_seed_gives_different_output(small: tuple[MemoryWriter, GroundTruth]) -> None:
    other = Profile.load_dict({**_small().model_dump(), "seed": 7}, source="test")
    assert _run(other)[0].files != small[0].files


def test_manifest_is_the_ground_truth(small: tuple[MemoryWriter, GroundTruth]) -> None:
    out, truth = small
    assert GroundTruth.model_validate_json(out.files[MANIFEST]) == truth
    assert json.loads(out.files[MANIFEST])["profile"] == "tiny"


def test_tiny_ground_truth_counts(tiny: tuple[MemoryWriter, GroundTruth]) -> None:
    _, t = tiny
    assert (t.landed_rows, t.distinct_events, t.duplicate_copies) == (50_500, 50_000, 500)
    assert (t.identical_copies, t.out_of_window, t.invalid_rows) == (350, 2, 10)
    assert (t.late_rows, t.purchases_rows) == (1_250, 3_500)
    assert sum(t.landed_rows_by_date.values()) == 50_500
    assert sum(t.purchases_rows_by_date.values()) == 3_500
    assert abs(t.hot_game_share - 0.37) <= 0.02


def test_tiny_files_hold_the_spec_counts(tiny: tuple[MemoryWriter, GroundTruth]) -> None:
    """Regression for the spec section 9 definitions, read from the files, not the manifest."""
    rows = _rows(tiny[0], "player_events")
    by_id: dict[object, list[dict[str, object]]] = defaultdict(list)
    for r in rows:
        by_id[r["event_id"]].append(r)
    invalid = sum(r["event_timestamp"] is None for r in rows)
    out_of_window = 0
    for copies in by_id.values():
        first = min(r["ingestion_timestamp"] for r in copies)  # type: ignore[type-var]
        out_of_window += sum(r["ingestion_timestamp"] - first > WINDOW for r in copies)  # type: ignore[operator]
    assert len(rows) == 50_500  # Bronze: rows x (1 + 1%)
    assert len(by_id) == 50_000  # profile rows = distinct events
    assert (out_of_window, invalid) == (2, 10)
    assert len(by_id) + out_of_window - invalid == 49_992  # Silver (spec 5a)
    assert len(_rows(tiny[0], "purchases")) == 3_500


@pytest.mark.parametrize("fixture", ["small", "tiny"])
def test_files_reproduce_the_ground_truth(fixture: str, request: pytest.FixtureRequest) -> None:
    out, t = request.getfixturevalue(fixture)
    rows = _rows(out, "player_events")
    assert len(rows) == t.landed_rows
    by_id: dict[str, list[dict[str, object]]] = defaultdict(list)
    for r in rows:
        by_id[str(r["event_id"])].append(r)
    assert len(by_id) == t.distinct_events
    assert len(rows) - len(by_id) == t.duplicate_copies == round(0.01 * t.distinct_events)
    full = Counter(tuple((k, v) for k, v in r.items() if k != "_path") for r in rows)
    assert sum(n - 1 for n in full.values()) == t.identical_copies
    assert t.identical_copies == round(0.7 * t.duplicate_copies)
    assert t.late_rows == round(0.025 * t.distinct_events)
    out_of_window = late = 0
    for copies in by_id.values():
        first = min(copies, key=lambda r: r["ingestion_timestamp"])  # type: ignore[arg-type, return-value]
        out_of_window += sum(
            r["ingestion_timestamp"] - first["ingestion_timestamp"] > WINDOW  # type: ignore[operator]
            for r in copies
        )
        ts = first["event_timestamp"]
        late += ts is not None and first["ingestion_timestamp"] - ts >= HOUR  # type: ignore[operator]
    assert out_of_window == t.out_of_window
    assert late == t.late_rows
    assert sum(r["event_timestamp"] is None for r in rows) == t.invalid_rows
    hot = sum(copies[0]["game_id"] == 1 for copies in by_id.values())
    assert hot / len(by_id) == t.hot_game_share
    dates = Counter(str(r["_path"]).split("/")[1].removeprefix("event_date=") for r in rows)
    assert dict(dates) == t.landed_rows_by_date
    assert len(_rows(out, "purchases")) == t.purchases_rows


def test_invalid_rows_are_never_duplicated(small: tuple[MemoryWriter, GroundTruth]) -> None:
    rows = _rows(small[0], "player_events")
    invalid = {r["event_id"] for r in rows if r["event_timestamp"] is None}
    assert len(invalid) == small[1].invalid_rows
    assert sum(r["event_id"] in invalid for r in rows) == len(invalid)


def test_schema_drift_is_a_clean_cutover(tiny: tuple[MemoryWriter, GroundTruth]) -> None:
    rows = _rows(tiny[0], "player_events")
    drift = [
        r
        for r in rows
        if "network_type" in json.loads(str(r["metadata"])) and r["event_timestamp"] is not None
    ]
    first = min(r["event_timestamp"] for r in drift)  # type: ignore[type-var]
    assert first == tiny[1].first_drift_ts
    assert first >= datetime(2026, 1, 3, tzinfo=UTC)
    for r in rows:
        meta = json.loads(str(r["metadata"]))
        assert meta["platform"] in ("PS5", "PS4")
        if "network_type" not in meta and r["event_timestamp"] is not None:
            assert r["event_timestamp"] < first
        assert meta["app_version"] == ("1.3.0" if "network_type" in meta else "1.2.0")


def test_event_date_comes_from_event_time(tiny: tuple[MemoryWriter, GroundTruth]) -> None:
    for source, column in (
        ("player_events", "event_timestamp"),
        ("purchases", "purchase_timestamp"),
    ):
        for r in _rows(tiny[0], source):
            if r[column] is not None:
                assert str(r["_path"]).split("/")[1] == f"event_date={r[column]:%Y-%m-%d}"  # type: ignore[str-format]


def test_one_file_per_event_date_producer_and_flush(tiny: tuple[MemoryWriter, GroundTruth]) -> None:
    flush = timedelta(minutes=60)
    for r in _rows(tiny[0], "player_events"):
        name = str(r["_path"]).rsplit("/", 1)[1]  # p<producer>-<flush start>.parquet
        producer, start = name.removesuffix(".parquet").split("-")
        begin = datetime.strptime(start, "%Y%m%dT%H%M").replace(tzinfo=UTC)
        assert producer == f"p{r['producer_id']}"
        assert begin <= r["ingestion_timestamp"] < begin + flush  # type: ignore[operator]


def test_winner_ordering_favours_the_later_delivery(
    small: tuple[MemoryWriter, GroundTruth],
) -> None:
    by_id: dict[object, list[dict[str, object]]] = defaultdict(list)
    for r in _rows(small[0], "player_events"):
        by_id[r["event_id"]].append(r)
    for copies in by_id.values():
        if len({(r["source_sequence_number"], r["ingestion_timestamp"]) for r in copies}) > 1:
            copies.sort(key=lambda r: r["ingestion_timestamp"])  # type: ignore[arg-type, return-value]
            seqs = [r["source_sequence_number"] for r in copies]
            assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs)  # type: ignore[type-var]


def test_every_purchase_player_exists_in_valid_player_events(
    tiny: tuple[MemoryWriter, GroundTruth],
) -> None:
    players = {r["player_id"] for r in _rows(tiny[0], "player_events") if r["event_timestamp"]}
    assert {r["player_id"] for r in _rows(tiny[0], "purchases")} <= players


@pytest.mark.parametrize("source", ["player_events", "purchases"])
def test_files_follow_the_contract_schema(
    source: str, small: tuple[MemoryWriter, GroundTruth]
) -> None:
    contract = load_contract(SOURCES / f"{source}.yaml")
    types = {"string": pa.string(), "int": pa.int32(), "long": pa.int64()}
    types |= {"double": pa.float64(), "timestamp": pa.timestamp("us", tz="UTC")}
    path = next(p for p in small[0].files if p.startswith(f"{source}/"))
    schema = pq.read_schema(pa.BufferReader(small[0].files[path]))
    assert [(f.name, f.type) for f in schema] == [(c.name, types[c.type]) for c in contract.columns]


class _FailAfter(MemoryWriter):
    def __init__(self, files: dict[str, bytes], limit: int) -> None:
        super().__init__()
        self.files, self.limit = files, limit

    def write(self, path: str, data: bytes) -> None:
        if self.limit == 0:
            raise OSError("killed")
        self.limit -= 1
        super().write(path, data)


def test_killed_run_leaves_no_manifest_and_rerun_is_identical(
    small: tuple[MemoryWriter, GroundTruth],
) -> None:
    files = dict(small[0].files)  # a previous complete run, manifest included
    with pytest.raises(OSError, match="killed"):
        generate(_small(), _FailAfter(files, limit=20))
    assert MANIFEST not in files  # the landing is not marked complete
    rerun = MemoryWriter()
    rerun.files = files
    generate(_small(), rerun)
    assert rerun.files == small[0].files


@pytest.mark.parametrize("fixture", ["small", "tiny"])
def test_late_after_close_counts_surviving_rows_past_the_horizon(
    fixture: str, request: pytest.FixtureRequest
) -> None:
    """Gold ground truth (spec 5a, Review Focus 3), recomputed from the files: Silver survivors
    are each identity's in-window winner plus every copy beyond the window; a survivor is late
    after close when its OWN ingestion - event time exceeds 48h."""
    out, t = request.getfixturevalue(fixture)
    by_id: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in _rows(out, "player_events"):
        if r["event_timestamp"] is not None:  # invalid rows are quarantined, never copied
            by_id[str(r["event_id"])].append(r)
    silver = late_after_close = 0
    for copies in by_id.values():
        anchor = min(r["ingestion_timestamp"] for r in copies)
        inside = [r for r in copies if r["ingestion_timestamp"] - anchor <= WINDOW]
        winner = max(inside, key=lambda r: (r["producer_id"], r["source_sequence_number"]))
        survivors = [winner, *(r for r in copies if r["ingestion_timestamp"] - anchor > WINDOW)]
        silver += len(survivors)
        late_after_close += sum(
            r["ingestion_timestamp"] - r["event_timestamp"] > HORIZON for r in survivors
        )
    assert silver == t.distinct_events + t.out_of_window - t.invalid_rows
    assert late_after_close == t.late_after_close
    assert 0 < t.late_after_close < t.late_rows + t.duplicate_copies
