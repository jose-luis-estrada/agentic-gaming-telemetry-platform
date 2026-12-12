"""Deterministic landing generator (plan Task 4).

generate() writes parquet files to `<source>/event_date=YYYY-MM-DD/p<producer>-<flush>.parquet`
(one file per event_date, producer and ingestion flush), then `_manifest.json` (the ground
truth) LAST: a landing without the manifest is incomplete. Each (day, producer) chunk has its
own random stream, so output depends only on the profile, never on timing or order.

generate_landing() is the pipeline entry point (Lead D1): it writes `_generating.json` (which
profile is being written) FIRST, skips a complete landing of the same profile, resumes an
interrupted one, and refuses anything else without writing or deleting a byte.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, ConfigDict, ValidationError

from telemetry.contracts import SourceContract, load_contract
from telemetry.generator.events import US, Chunk, generate_events
from telemetry.generator.profiles import Profile
from telemetry.generator.purchases import generate_purchases
from telemetry.generator.writer import Writer

__all__ = [
    "MANIFEST",
    "MARKER",
    "Chunk",
    "GroundTruth",
    "LandingConflict",
    "generate",
    "generate_landing",
    "invalid_fields",
    "plan_chunks",
]

MANIFEST = "_manifest.json"
MARKER = "_generating.json"  # written before any data file: names the profile being written
SOURCES = Path(__file__).resolve().parents[3] / "config" / "sources"
ARROW_TYPES = {
    "string": pa.string(),
    "int": pa.int32(),
    "long": pa.int64(),
    "double": pa.float64(),
    "timestamp": pa.timestamp("us", tz="UTC"),
}


class GroundTruth(BaseModel):
    """What the landing holds; reconcile compares every layer against it."""

    model_config = ConfigDict(frozen=True)

    profile: str
    seed: int
    landed_rows: int  # player_events rows in landing, copies and invalid rows included
    distinct_events: int  # distinct event_id
    duplicate_copies: int  # landed_rows - distinct_events
    identical_copies: int  # copies byte-identical to their original
    out_of_window: int  # copies ingested > dedup window after the first delivery (survive)
    late_rows: int  # events first delivered 1h..late_max_hours after event time
    late_after_close: int  # Silver rows whose ingestion - event time > 48h (Gold horizon)
    invalid_rows: int  # null event_timestamp (quarantined); never copied, never late
    hot_game_share: float  # share of distinct events in game 1
    first_drift_ts: datetime  # earliest event_timestamp with network_type in metadata
    purchases_rows: int
    landed_rows_by_date: dict[str, int]
    purchases_rows_by_date: dict[str, int]


def _split(total: int, parts: int) -> list[int]:
    base, extra = divmod(total, parts)
    return [base + (1 if i < extra else 0) for i in range(parts)]


def plan_chunks(profile: Profile) -> list[Chunk]:
    """Split every exact total over the (day, producer) chunks, in that order."""
    k = profile.days * profile.producers
    columns = zip(
        _split(profile.landed_rows, k),
        _split(profile.duplicate_copies, k),
        _split(profile.identical_copies, k),
        _split(profile.out_of_window_copies, k),
        _split(profile.null_timestamp_rows, k),
        _split(profile.late_rows, k),
        strict=True,
    )
    chunks, offset = [], 0
    for i, (rows, copies, identical, oow, invalid, late) in enumerate(columns):
        chunk = Chunk(
            i // profile.producers,
            i % profile.producers + 1,
            rows,
            copies,
            identical,
            oow,
            invalid,
            late,
            offset,
        )
        if identical + oow > copies or copies + invalid + late > chunk.originals:
            raise ValueError(f"chunk {i} is too small for its defects: {chunk}")
        chunks.append(chunk)
        offset += chunk.originals
    return chunks


def _schema(contract: SourceContract) -> pa.Schema:
    return pa.schema([pa.field(c.name, ARROW_TYPES[c.type]) for c in contract.columns])


def _files(
    table: pa.Table, times_us: np.ndarray, epoch_us: int, flush_us: int, prefix: str
) -> Iterator[tuple[str, bytes]]:
    """Split time-sorted rows into one parquet file per flush interval."""
    flush = (times_us - epoch_us) // flush_us
    bounds = [0, *(np.flatnonzero(np.diff(flush)) + 1).tolist(), len(flush)]
    for start, end in pairwise(bounds):
        begin = datetime.fromtimestamp((epoch_us + int(flush[start]) * flush_us) / US, UTC)
        sink = pa.BufferOutputStream()
        pq.write_table(table.slice(start, end - start), sink)
        yield f"{prefix}-{begin:%Y%m%dT%H%M}.parquet", sink.getvalue().to_pybytes()


def generate(profile: Profile, out: Writer, sources: Path = SOURCES) -> GroundTruth:
    out.delete(MANIFEST)  # a rerun is incomplete until its own manifest is written
    events_contract = load_contract(sources / "player_events.yaml")
    window = events_contract.dedup_window_hours
    if window is None:
        raise ValueError("player_events contract needs dedup_window_hours")
    events_schema = _schema(events_contract)
    purchases_schema = _schema(load_contract(sources / "purchases.yaml"))
    epoch_us = int(datetime(*profile.start_date.timetuple()[:3], tzinfo=UTC).timestamp()) * US
    flush_us = profile.flush_minutes * 60 * US

    chunks = plan_chunks(profile)
    landed_by_date: dict[str, int] = {}
    purchases_by_date: dict[str, int] = {}
    hot, first_drift, late_after_close = 0, None, 0
    for day in range(profile.days):
        date = f"{profile.start_date + timedelta(days=day):%Y-%m-%d}"
        players = []
        for chunk in chunks[day * profile.producers : (day + 1) * profile.producers]:
            ev = generate_events(profile, chunk, epoch_us, window, events_schema)
            prefix = f"player_events/event_date={date}/p{chunk.producer}"
            for path, data in _files(ev.table, ev.ingest_us, epoch_us, flush_us, prefix):
                out.write(path, data)
            landed_by_date[date] = landed_by_date.get(date, 0) + chunk.rows
            players.append(ev.valid_players)
            hot += ev.hot_events
            late_after_close += ev.late_after_close
            if ev.first_drift_us is not None:
                first_drift = min(first_drift or ev.first_drift_us, ev.first_drift_us)
        table, ts = generate_purchases(
            profile,
            day,
            epoch_us,
            np.unique(np.concatenate(players)),
            day * profile.purchases_per_day,
            purchases_schema,
        )
        for path, data in _files(table, ts, epoch_us, flush_us, f"purchases/event_date={date}/p1"):
            out.write(path, data)
        purchases_by_date[date] = profile.purchases_per_day

    if first_drift is None:
        raise ValueError("no event carries the schema drift")
    truth = GroundTruth(
        profile=profile.name,
        seed=profile.seed,
        landed_rows=profile.landed_rows,
        distinct_events=profile.distinct_events,
        duplicate_copies=profile.duplicate_copies,
        identical_copies=profile.identical_copies,
        out_of_window=profile.out_of_window_copies,
        late_rows=profile.late_rows,
        late_after_close=late_after_close,
        invalid_rows=profile.null_timestamp_rows,
        hot_game_share=hot / profile.distinct_events,
        first_drift_ts=datetime.fromtimestamp(first_drift / US, UTC),
        purchases_rows=profile.days * profile.purchases_per_day,
        landed_rows_by_date=landed_by_date,
        purchases_rows_by_date=purchases_by_date,
    )
    out.write(MANIFEST, truth.model_dump_json(indent=2).encode())
    return truth


def invalid_fields(exc: ValidationError) -> str:
    """Field names and messages only: never the manifest content."""
    return "; ".join(
        f"{'.'.join(map(str, e['loc'])) or 'document'}: {e['msg']}"
        for e in exc.errors(include_input=False)
    )


class LandingConflict(RuntimeError):
    """The landing holds something other than this profile's data; nothing was changed."""


def _identity(name: str, seed: int, landed: int, distinct: int, purchases: int) -> str:
    counts = f"{landed} landed, {distinct} distinct, {purchases} purchases"
    return f"profile {name!r} seed {seed} ({counts})"


def _profile_identity(profile: Profile) -> str:
    purchases = profile.days * profile.purchases_per_day
    return _identity(
        profile.name, profile.seed, profile.landed_rows, profile.distinct_events, purchases
    )


def generate_landing(profile: Profile, out: Writer) -> tuple[GroundTruth, bool]:
    """Generate the landing once; returns (truth, generated). Never overwrites another landing.

    - complete landing (manifest) of the same profile: skipped, nothing written;
    - complete landing of another profile, or an unreadable manifest: LandingConflict;
    - no manifest, marker of the same profile (an interrupted run): resumed. The output is
      deterministic, so rewritten paths get identical bytes;
    - no manifest and a marker of another profile, or files without a marker: LandingConflict.
    """
    wanted = _profile_identity(profile)
    manifest = out.read(MANIFEST)
    if manifest is not None:
        try:
            truth = GroundTruth.model_validate_json(manifest)
        except ValidationError as exc:
            raise LandingConflict(
                f"{MANIFEST} is unreadable ({invalid_fields(exc)}); refusing to touch it"
            ) from None
        found = _identity(
            truth.profile,
            truth.seed,
            truth.landed_rows,
            truth.distinct_events,
            truth.purchases_rows,
        )
        if found != wanted:
            raise LandingConflict(
                f"landing holds {found}, not {wanted}: reset the lake or use another --prefix"
            )
        return truth, False
    marker = out.read(MARKER)
    if marker is None and not out.is_empty():
        raise LandingConflict(
            f"landing has files but no manifest and no {MARKER}: inspect it before generating"
        )
    if marker is not None and marker.decode() != wanted:
        raise LandingConflict(
            f"landing holds an interrupted generation of {marker.decode()}, not {wanted}"
        )
    out.write(MARKER, wanted.encode())
    return generate(profile, out), True
