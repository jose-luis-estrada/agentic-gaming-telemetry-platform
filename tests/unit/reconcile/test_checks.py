"""Reconcile checks on fabricated counts (plan Task 8, spec section 9)."""

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from telemetry.generator import GroundTruth
from telemetry.reconcile.checks import Measured, checks, failed

DRIFT = datetime(2026, 1, 4, 0, 0, 7, tzinfo=UTC)
# dev-like truth: 5,000,000 distinct events + 50,000 copies, 5 copies out of the dedup window.
TRUTH = GroundTruth(
    profile="dev",
    seed=42,
    landed_rows=5_050_000,
    distinct_events=5_000_000,
    duplicate_copies=50_000,
    identical_copies=35_000,
    out_of_window=5,
    late_rows=125_000,
    late_after_close=60_000,
    invalid_rows=0,
    hot_game_share=0.37,
    first_drift_ts=DRIFT,
    purchases_rows=350_000,
    landed_rows_by_date={},
    purchases_rows_by_date={},
)
GOOD = Measured(
    bronze_player_events=5_050_000,
    bronze_purchases=350_000,
    quarantine_player_events=0,
    quarantine_purchases=0,
    silver_player_events=5_000_005,
    silver_purchases=350_000,
    valid_events=5_000_000,
    late_events=125_000,
    hot_game_events=1_850_000,
    first_drift_ts=DRIFT,
    old_schema_after_drift=0,
    gold_within=4_940_005,
    gold_late_after_close=60_000,
    gold_purchases=350_000,
)


def test_a_consistent_run_passes_every_check() -> None:
    results = checks(GOOD, TRUTH)
    assert failed(results) == []
    assert {r.name for r in results} == {
        "bronze_player_events",
        "bronze_purchases",
        "quarantine_player_events",
        "quarantine_purchases",
        "silver_player_events",
        "silver_purchases",
        "schema_drift_cutover",
        "first_drift_ts",
        "late_events",
        "late_fraction",
        "hot_game_share",
        "gold_horizon_split",
        "gold_late_after_close",
        "gold_purchases",
    }


def test_spec_dev_numbers_are_the_expected_values() -> None:
    expected = {r.name: r.expected for r in checks(GOOD, TRUTH)}
    assert expected["bronze_player_events"] == 5_050_000  # rows x (1 + dup)
    assert expected["silver_player_events"] == 5_000_005  # distinct + out-of-window - quarantined


def test_silver_subtracts_the_quarantined_rows() -> None:
    truth = TRUTH.model_copy(update={"invalid_rows": 10})
    measured = replace(
        GOOD, quarantine_player_events=10, silver_player_events=4_999_995, gold_within=4_939_995
    )
    assert failed(checks(measured, truth)) == []


@pytest.mark.parametrize(
    ("change", "check"),
    [
        ({"bronze_player_events": 5_050_001}, "bronze_player_events"),
        ({"bronze_purchases": 349_999}, "bronze_purchases"),
        ({"quarantine_player_events": 1}, "quarantine_player_events"),
        ({"quarantine_purchases": 1}, "quarantine_purchases"),
        ({"silver_purchases": 349_999}, "silver_purchases"),
        ({"old_schema_after_drift": 1}, "schema_drift_cutover"),
        ({"first_drift_ts": datetime(2026, 1, 4, tzinfo=UTC)}, "first_drift_ts"),
        ({"first_drift_ts": None}, "first_drift_ts"),
        ({"late_events": 124_999}, "late_events"),
        ({"gold_late_after_close": 59_999, "gold_within": 4_940_006}, "gold_late_after_close"),
        ({"gold_within": 4_940_004}, "gold_horizon_split"),
        ({"gold_purchases": 349_999}, "gold_purchases"),
    ],
)
def test_each_mismatch_fails_only_its_own_check(change: dict[str, object], check: str) -> None:
    results = checks(replace(GOOD, **change), TRUTH)  # type: ignore[arg-type]
    assert [r.name for r in failed(results)] == [check]


def test_a_silver_mismatch_also_breaks_the_gold_split() -> None:
    results = checks(replace(GOOD, silver_player_events=5_000_004), TRUTH)
    assert [r.name for r in failed(results)] == ["silver_player_events", "gold_horizon_split"]


# Tolerances (spec section 9): late fraction 2.5% +/- 0.5%, hot game share 0.37 +/- 0.02, both
# inclusive at the edge. Measured on 100,000 distinct valid events so the edges are exact.
@pytest.mark.parametrize(
    ("late", "ok"), [(2_000, True), (3_000, True), (1_999, False), (3_001, False)]
)
def test_late_fraction_tolerance_edges(late: int, ok: bool) -> None:
    measured = replace(GOOD, valid_events=100_000, late_events=late, hot_game_events=37_000)
    result = next(r for r in checks(measured, TRUTH) if r.name == "late_fraction")
    assert result.ok is ok
    assert result.actual == pytest.approx(late / 100_000)


@pytest.mark.parametrize(
    ("hot", "ok"), [(35_000, True), (39_000, True), (34_999, False), (39_001, False)]
)
def test_hot_game_share_tolerance_edges(hot: int, ok: bool) -> None:
    measured = replace(GOOD, valid_events=100_000, late_events=2_500, hot_game_events=hot)
    result = next(r for r in checks(measured, TRUTH) if r.name == "hot_game_share")
    assert result.ok is ok


def test_no_valid_events_fails_the_fractions_instead_of_dividing_by_zero() -> None:
    measured = replace(GOOD, valid_events=0, late_events=0, hot_game_events=0)
    names = [r.name for r in failed(checks(measured, TRUTH))]
    assert "late_fraction" in names and "hot_game_share" in names


def test_an_outdated_manifest_is_reported_by_field_not_as_a_traceback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Review PR #15 r1: the canonical dev manifest predates late_after_close."""
    import json

    import telemetry.generator.writer as writer
    from telemetry.environment import load_environment
    from telemetry.generator import MANIFEST
    from telemetry.reconcile import TruthUnavailable, load_truth

    old = json.loads(TRUTH.model_dump_json())
    del old["late_after_close"]

    class Landing(writer.MemoryWriter):
        root = "lake/landing"

    landing = Landing()
    landing.files[MANIFEST] = json.dumps(old).encode()
    monkeypatch.setattr(writer, "landing_writer", lambda envt: landing)
    envt = load_environment("local", {"AWS_ACCESS_KEY_ID": "a", "AWS_SECRET_ACCESS_KEY": "b"})
    with pytest.raises(TruthUnavailable, match="late_after_close"):
        load_truth(envt)
    landing.files.clear()
    with pytest.raises(TruthUnavailable, match=r"no _manifest\.json"):
        load_truth(envt)
