"""dbt project settings that must agree with the source contracts (plan Task 6)."""

from pathlib import Path

import yaml

from telemetry.contracts import load_contract

ROOT = Path(__file__).parents[2]


def test_dbt_dedup_window_matches_the_player_events_contract() -> None:
    project = yaml.safe_load((ROOT / "dbt" / "dbt_project.yml").read_text())
    contract = load_contract(ROOT / "config" / "sources" / "player_events.yaml")
    assert project["vars"]["dedup_window_hours"] == contract.dedup_window_hours == 72


def test_dbt_late_horizon_matches_the_generator_ground_truth() -> None:
    from telemetry.generator.events import LATE_HORIZON_HOURS

    project = yaml.safe_load((ROOT / "dbt" / "dbt_project.yml").read_text())
    assert project["vars"]["late_horizon_hours"] == LATE_HORIZON_HOURS == 48
