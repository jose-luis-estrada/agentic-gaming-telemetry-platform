"""Generator profiles: config/manifests/{tiny,dev}.json (spec section 3, decision D4)."""

from datetime import date

import pytest

from telemetry.generator import plan_chunks
from telemetry.generator.profiles import Profile, ProfileError, load_profile


def test_dev_profile_matches_the_spec() -> None:
    p = load_profile("dev")
    assert (p.seed, p.rows, p.start_date, p.days) == (42, 5_000_000, date(2026, 1, 1), 7)
    assert (p.games, p.hot_game_share, p.producers, p.flush_minutes) == (4, 0.37, 4, 5)
    assert (p.late_fraction, p.late_max_hours) == (0.025, 72)
    assert (p.duplicate_fraction, p.identical_fraction, p.out_of_window_copies) == (0.01, 0.7, 5)
    assert (p.drift_day, p.platforms) == (3, ["PS5", "PS4"])
    assert (p.version_before_drift, p.version_after_drift) == ("1.2.0", "1.3.0")
    assert p.null_timestamp_rows == 0


def test_tiny_profile_matches_decision_d4() -> None:
    p = load_profile("tiny")
    assert (p.rows, p.days, p.producers, p.flush_minutes) == (50_000, 7, 2, 60)
    assert (p.out_of_window_copies, p.null_timestamp_rows) == (2, 10)
    dev = load_profile("dev")
    for field in ("late_fraction", "duplicate_fraction", "identical_fraction", "hot_game_share"):
        assert getattr(p, field) == getattr(dev, field)  # same defect fractions


# Spec section 9 / plan Task 8: rows are distinct events; 1% copies come on top.
# dev: Bronze = rows x (1 + dup) = 5,050,000; Silver = distinct + out-of-window = 5,000,005.
SPEC_COUNTS = {
    # name: (landed, distinct, copies, identical, late, silver)
    "dev": (5_050_000, 5_000_000, 50_000, 35_000, 125_000, 5_000_005),
    "tiny": (50_500, 50_000, 500, 350, 1_250, 49_992),  # silver = 50,000 + 2 - 10
}


@pytest.mark.parametrize("name", ["dev", "tiny"])
def test_derived_counts_match_the_spec(name: str) -> None:
    p = load_profile(name)  # type: ignore[arg-type]
    landed, distinct, copies, identical, late, silver = SPEC_COUNTS[name]
    assert (p.landed_rows, p.distinct_events, p.duplicate_copies) == (landed, distinct, copies)
    assert (p.identical_copies, p.late_rows) == (identical, late)
    assert p.distinct_events + p.out_of_window_copies - p.null_timestamp_rows == silver


@pytest.mark.parametrize("name", ["dev", "tiny"])
def test_chunks_split_every_total_exactly_and_respect_the_row_cap(name: str) -> None:
    p = load_profile(name)  # type: ignore[arg-type]
    chunks = plan_chunks(p)
    assert len(chunks) == p.days * p.producers
    assert sum(c.rows for c in chunks) == p.landed_rows == SPEC_COUNTS[name][0]
    assert sum(c.originals for c in chunks) == p.distinct_events == SPEC_COUNTS[name][1]
    assert sum(c.copies for c in chunks) == p.duplicate_copies
    assert sum(c.identical for c in chunks) == p.identical_copies
    assert sum(c.out_of_window for c in chunks) == p.out_of_window_copies
    assert sum(c.invalid for c in chunks) == p.null_timestamp_rows
    assert sum(c.late for c in chunks) == p.late_rows
    assert max(c.rows for c in chunks) <= p.max_chunk_rows  # memory bound: one chunk at a time


def test_profile_rejects_a_chunk_cap_below_the_chunk_size() -> None:
    raw = load_profile("dev").model_dump()
    with pytest.raises(ProfileError, match="max_chunk_rows 1000 < 180358 rows per chunk"):
        Profile.load_dict({**raw, "max_chunk_rows": 1000}, source="test")


def test_profile_rejects_more_out_of_window_copies_than_non_identical_copies() -> None:
    raw = load_profile("tiny").model_dump()
    with pytest.raises(ProfileError, match="out_of_window_copies 151 > 150 non-identical copies"):
        Profile.load_dict({**raw, "out_of_window_copies": 151}, source="test")


def test_unknown_profile_is_rejected() -> None:
    with pytest.raises(ProfileError, match=r"no profile .*huge\.json"):
        load_profile("huge")  # type: ignore[arg-type]
