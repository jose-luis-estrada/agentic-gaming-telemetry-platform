"""Reconcile every layer against the landing manifest (plan Task 8, spec section 9).

`measure` reads the lake with Spark; `checks.checks` compares the numbers with the ground truth.
The truth is the landing's own `_manifest.json`, written last by the generator.
"""

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from pydantic import ValidationError

from telemetry.generator import MANIFEST, GroundTruth, invalid_fields
from telemetry.reconcile.checks import CheckResult, Measured, checks, failed

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from telemetry.environment import Environment

__all__ = [
    "CheckResult",
    "Measured",
    "TruthUnavailable",
    "failed",
    "load_truth",
    "measure",
    "reconcile",
]

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
HOUR_US = 3_600_000_000  # generator: on-time events arrive within a minute, late ones >= 1h


class TruthUnavailable(RuntimeError):
    """The landing has no usable manifest (never finished, or written by an older generator)."""


def load_truth(envt: "Environment") -> GroundTruth:
    from telemetry.generator.writer import landing_writer

    writer = landing_writer(envt)
    data = writer.read(MANIFEST)
    if data is None:
        raise TruthUnavailable(f"no {MANIFEST} in {writer.root}: run generate first")
    try:
        return GroundTruth.model_validate_json(data)
    except ValidationError as exc:
        raise TruthUnavailable(
            f"{MANIFEST} in {writer.root} is unreadable ({invalid_fields(exc)}): "
            "it was written by an older generator; regenerate or upgrade it"
        ) from None


def _scalar(spark: "SparkSession", sql: str) -> int:
    value = spark.sql(sql).collect()[0][0]
    return int(value or 0)


def measure(spark: "SparkSession", db_prefix: str = "") -> Measured:
    bronze, quarantine = f"{db_prefix}bronze", f"{db_prefix}quarantine"
    silver = f"{db_prefix}silver.silver_player_events"
    gold = f"{db_prefix}gold"
    has_network = "get_json_object(metadata, '$.network_type') is not null"
    # One row per event_id over valid Bronze rows: Bronze keeps every delivery, while Silver keeps
    # only the dedup winner, often a later in-window copy (ADR-0005), so Silver cannot tell when
    # an event was first delivered. Invalid rows (null event_timestamp) are never late or copied.
    events = spark.sql(f"""
        select count(*) as events,
               coalesce(sum(case when first_us - event_us >= {HOUR_US} then 1 else 0 end), 0),
               coalesce(sum(case when game_id = 1 then 1 else 0 end), 0)
        from (
            select event_id,
                   min(unix_micros(ingestion_timestamp)) as first_us,
                   min(unix_micros(event_timestamp)) as event_us,  -- copies share it
                   min(game_id) as game_id
            from {bronze}.player_events
            where event_timestamp is not null
            group by event_id
        )
    """).collect()[0]
    drift = spark.sql(
        f"select min(unix_micros(event_timestamp)) from {silver} where {has_network}"
    ).collect()[0][0]
    old_after = 0
    if drift is not None:
        old_after = _scalar(
            spark,
            f"select count(*) from {silver} where not ({has_network}) "
            f"and unix_micros(event_timestamp) >= {drift}",
        )
    return Measured(
        bronze_player_events=_scalar(spark, f"select count(*) from {bronze}.player_events"),
        bronze_purchases=_scalar(spark, f"select count(*) from {bronze}.purchases"),
        quarantine_player_events=_scalar(spark, f"select count(*) from {quarantine}.player_events"),
        quarantine_purchases=_scalar(spark, f"select count(*) from {quarantine}.purchases"),
        silver_player_events=_scalar(spark, f"select count(*) from {silver}"),
        silver_purchases=_scalar(spark, f"select count(*) from {db_prefix}silver.silver_purchases"),
        valid_events=int(events[0]),
        late_events=int(events[1]),
        hot_game_events=int(events[2]),
        first_drift_ts=None if drift is None else EPOCH + timedelta(microseconds=drift),
        old_schema_after_drift=old_after,
        gold_within=_scalar(spark, f"select sum(events) from {gold}.player_daily"),
        gold_late_after_close=_scalar(spark, f"select count(*) from {gold}.late_after_close"),
        gold_purchases=_scalar(spark, f"select sum(purchases) from {gold}.revenue_daily"),
    )


def reconcile(spark: "SparkSession", truth: GroundTruth, db_prefix: str = "") -> list[CheckResult]:
    return checks(measure(spark, db_prefix), truth)
