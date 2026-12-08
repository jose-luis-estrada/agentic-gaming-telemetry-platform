"""player_events for one (day, producer) chunk, with the seeded defects (spec 5a)."""

import json
from dataclasses import dataclass

import numpy as np
import pyarrow as pa

from telemetry.generator.profiles import Profile

US = 1_000_000
HOUR_US = 3600 * US
DAY_US = 24 * HOUR_US
LATE_HORIZON_HOURS = 48  # Gold accepts ingestion - event <= 48h (spec 5a); = dbt var
EVENT_TYPES = ["session_start", "match_start", "match_end", "level_up", "session_end"]
NETWORK_TYPES = ["wifi", "ethernet"]


@dataclass(frozen=True)
class Chunk:
    day: int  # 0-based
    producer: int  # 1-based
    rows: int
    copies: int
    identical: int
    out_of_window: int
    invalid: int
    late: int
    id_offset: int  # first event number of this chunk's originals

    @property
    def originals(self) -> int:
        return self.rows - self.copies


@dataclass(frozen=True)
class EventChunk:
    table: pa.Table  # sorted by ingestion time; event_date is the chunk's day
    ingest_us: np.ndarray  # per row, aligned with table
    valid_players: np.ndarray  # player numbers seen in rows with an event_timestamp
    hot_events: int  # distinct events of game 1
    late_after_close: int  # Silver survivors whose own ingestion - event > the horizon
    first_drift_us: int | None  # earliest valid event time carrying network_type


def _metadata(profile: Profile) -> list[str]:
    before = [
        json.dumps({"app_version": profile.version_before_drift, "platform": p}, sort_keys=True)
        for p in profile.platforms
    ]
    after = [
        json.dumps(
            {"app_version": profile.version_after_drift, "network_type": n, "platform": p},
            sort_keys=True,
        )
        for p in profile.platforms
        for n in NETWORK_TYPES
    ]
    return before + after


def generate_events(
    profile: Profile, chunk: Chunk, epoch_us: int, window_hours: int, schema: pa.Schema
) -> EventChunk:
    rng = np.random.default_rng([profile.seed, 0, chunk.day, chunk.producer])
    n = chunk.originals
    day_start = epoch_us + chunk.day * DAY_US

    event_us = day_start + rng.integers(0, DAY_US, n)
    delay = rng.integers(0, 60 * US, n)  # on time: within a minute
    late = rng.choice(n, chunk.late, replace=False)
    delay[late] = rng.integers(HOUR_US, profile.late_max_hours * HOUR_US + 1, chunk.late)
    ingest_us = event_us + delay

    shares = [profile.hot_game_share] + [(1 - profile.hot_game_share) / (profile.games - 1)] * (
        profile.games - 1
    )
    game = rng.choice(np.arange(1, profile.games + 1, dtype=np.int32), n, p=shares)
    player = rng.integers(0, profile.players, n)
    event_type = rng.integers(0, len(EVENT_TYPES), n)
    platform = rng.integers(0, len(profile.platforms), n)
    network = rng.integers(0, len(NETWORK_TYPES), n)
    drift = event_us >= epoch_us + (profile.drift_day - 1) * DAY_US
    meta = np.where(
        drift, len(profile.platforms) + platform * len(NETWORK_TYPES) + network, platform
    )

    # One copy per copied original; invalid rows are neither copied nor late.
    copied = rng.choice(n, chunk.copies, replace=False)
    eligible = np.setdiff1d(np.arange(n), np.concatenate([copied, late]))
    invalid = rng.choice(eligible, chunk.invalid, replace=False)
    non_identical = chunk.copies - chunk.identical
    in_window = non_identical - chunk.out_of_window
    copy_delay = np.concatenate(
        [
            np.zeros(chunk.identical, dtype=np.int64),  # byte-identical: same delivery
            rng.integers(60 * US, (window_hours - 1) * HOUR_US, in_window),
            rng.integers(
                (window_hours + 1) * HOUR_US, (window_hours + 24) * HOUR_US, chunk.out_of_window
            ),
        ]
    )
    src = np.concatenate([np.arange(n), copied])
    row_ingest = np.concatenate([ingest_us, ingest_us[copied] + copy_delay])

    # Sequence numbers are unique per producer and rise with ingestion within this (day, producer)
    # chunk, which holds every copy of its events; identical copies reuse the original's.
    delivers = np.concatenate([np.ones(n, bool), copy_delay > 0])
    deliveries = np.flatnonzero(delivers)
    order = deliveries[np.lexsort((deliveries, row_ingest[deliveries]))]
    seq = np.empty(len(src), dtype=np.int64)
    seq[order] = (chunk.day + 1) * 10**9 + np.arange(len(order))
    identical_rows = np.arange(n, n + chunk.identical)
    seq[identical_rows] = seq[copied[: chunk.identical]]

    event_ts = pa.array(event_us[src], pa.timestamp("us", tz="UTC"), mask=np.isin(src, invalid))
    columns = {
        "event_id": pa.array([f"e{chunk.id_offset + i:010d}" for i in src]),
        "player_id": pa.array([f"pl{i:07d}" for i in player[src]]),
        "game_id": pa.array(game[src], pa.int32()),
        "event_type": pa.array(EVENT_TYPES).take(pa.array(event_type[src])),
        "event_timestamp": event_ts,
        "ingestion_timestamp": pa.array(row_ingest, pa.timestamp("us", tz="UTC")),
        "producer_id": pa.array(np.full(len(src), chunk.producer, np.int32)),
        "source_sequence_number": pa.array(seq),
        "metadata": pa.array(_metadata(profile)).take(pa.array(meta[src])),
        "stack_trace": pa.nulls(len(src), pa.string()),  # crashes are deferred (spec section 3)
    }
    table = pa.table([columns[f.name] for f in schema], schema=schema)
    by_time = np.lexsort((seq, row_ingest))

    valid = np.setdiff1d(np.arange(n), invalid)
    # Silver survivors (ADR-0005): an in-window copy is delivered later with a higher sequence,
    # so it wins over its original; an out-of-window copy survives next to its original.
    in_win = slice(chunk.identical, chunk.identical + in_window)
    beyond = slice(chunk.identical + in_window, chunk.copies)
    winner_ingest = ingest_us.copy()
    winner_ingest[copied[in_win]] += copy_delay[in_win]
    horizon = LATE_HORIZON_HOURS * HOUR_US
    late_after_close = int((winner_ingest[valid] - event_us[valid] > horizon).sum()) + int(
        (ingest_us[copied[beyond]] + copy_delay[beyond] - event_us[copied[beyond]] > horizon).sum()
    )
    drift_valid = event_us[valid][drift[valid]]
    return EventChunk(
        table=table.take(pa.array(by_time)),
        ingest_us=row_ingest[by_time],
        valid_players=np.unique(player[valid]),
        hot_events=int((game == 1).sum()),
        late_after_close=late_after_close,
        first_drift_us=int(drift_valid.min()) if len(drift_valid) else None,
    )
