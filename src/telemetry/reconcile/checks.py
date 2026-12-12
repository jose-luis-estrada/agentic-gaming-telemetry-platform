"""Compare measured layer counts with the landing's ground truth (spec section 9).

Pure: the numbers come from `telemetry.reconcile.measure`, so every check is unit-testable.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import NamedTuple

from telemetry.generator import GroundTruth

# Spec section 9 tolerances, inclusive at the edge.
LATE_FRACTION, LATE_TOLERANCE = 0.025, 0.005
HOT_GAME_SHARE, HOT_GAME_TOLERANCE = 0.37, 0.02


@dataclass(frozen=True)
class Measured:
    """What the lake holds after a run. Distinct counts are of `event_id` over valid Bronze rows."""

    bronze_player_events: int
    bronze_purchases: int
    quarantine_player_events: int
    quarantine_purchases: int
    silver_player_events: int  # rows: one per (event_id, dedup_group)
    silver_purchases: int
    valid_events: int  # distinct event_id with an event_timestamp (Bronze; = Silver identities)
    late_events: int  # distinct event_id first delivered >= 1h after its event time
    hot_game_events: int  # distinct event_id in game 1, the generator's hot game
    first_drift_ts: datetime | None  # earliest event_timestamp carrying network_type
    old_schema_after_drift: int  # rows without network_type at or after first_drift_ts
    gold_within: int  # sum(player_daily.events): Silver rows inside the 48h horizon
    gold_late_after_close: int  # late_after_close rows
    gold_purchases: int  # sum(revenue_daily.purchases)


class CheckResult(NamedTuple):
    name: str
    expected: object
    actual: object
    ok: bool


def _equal(name: str, expected: object, actual: object) -> CheckResult:
    return CheckResult(name, expected, actual, expected == actual)


def _within(name: str, part: int, whole: int, target: float, tolerance: float) -> CheckResult:
    if whole == 0:
        return CheckResult(name, f"{target} ± {tolerance}", None, False)
    share = part / whole
    # Rounded so that an edge such as 0.39 - 0.37 is not lost to float error.
    return CheckResult(
        name, f"{target} ± {tolerance}", share, round(abs(share - target), 9) <= tolerance
    )


def checks(m: Measured, truth: GroundTruth) -> list[CheckResult]:
    silver = truth.distinct_events + truth.out_of_window - truth.invalid_rows
    return [
        _equal("bronze_player_events", truth.landed_rows, m.bronze_player_events),
        _equal("bronze_purchases", truth.purchases_rows, m.bronze_purchases),
        _equal("quarantine_player_events", truth.invalid_rows, m.quarantine_player_events),
        _equal("quarantine_purchases", 0, m.quarantine_purchases),  # purchases seed no defects
        _equal("silver_player_events", silver, m.silver_player_events),
        _equal("silver_purchases", truth.purchases_rows, m.silver_purchases),
        _equal("schema_drift_cutover", 0, m.old_schema_after_drift),
        _equal("first_drift_ts", truth.first_drift_ts, m.first_drift_ts),
        _equal("late_events", truth.late_rows, m.late_events),
        _within("late_fraction", m.late_events, m.valid_events, LATE_FRACTION, LATE_TOLERANCE),
        _within(
            "hot_game_share", m.hot_game_events, m.valid_events, HOT_GAME_SHARE, HOT_GAME_TOLERANCE
        ),
        _equal(
            "gold_horizon_split", m.silver_player_events, m.gold_within + m.gold_late_after_close
        ),
        _equal("gold_late_after_close", truth.late_after_close, m.gold_late_after_close),
        _equal("gold_purchases", truth.purchases_rows, m.gold_purchases),
    ]


def failed(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if not r.ok]
