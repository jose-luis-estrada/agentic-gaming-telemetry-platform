"""Row rules on pure rows (plan Task 5; Lead decision 2026-12-08: null ingestion_timestamp)."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from telemetry.contracts import load_contract
from telemetry.quality.rules import evaluate_rules

SOURCES = Path(__file__).parents[3] / "config" / "sources"
TS = datetime(2026, 1, 1, tzinfo=UTC)
EVENT = {
    "event_id": "e1",
    "player_id": "pl1",
    "game_id": 1,
    "event_type": "session_start",
    "event_timestamp": TS,
    "ingestion_timestamp": TS,
    "producer_id": 1,
    "source_sequence_number": 1,
    "metadata": "{}",
    "stack_trace": None,
}
PURCHASE = {
    "purchase_id": "pu1",
    "player_id": "pl1",
    "item_id": "i1",
    "item_category": "c",
    "currency": "USD",
    "price_usd": 1.0,
    "purchase_timestamp": TS,
}


@pytest.mark.parametrize(
    ("change", "failed"),
    [
        ({}, []),
        ({"stack_trace": None, "player_id": None}, []),  # unruled columns may be null
        ({"event_id": None}, ["not_null_event_id"]),
        ({"event_timestamp": None}, ["not_null_event_timestamp"]),
        ({"ingestion_timestamp": None}, ["not_null_ingestion_timestamp"]),
        (
            {"event_timestamp": None, "ingestion_timestamp": None},
            ["not_null_event_timestamp", "not_null_ingestion_timestamp"],
        ),
    ],
)
def test_player_events_rules(change: dict[str, object], failed: list[str]) -> None:
    contract = load_contract(SOURCES / "player_events.yaml")
    assert evaluate_rules(contract, {**EVENT, **change}) == failed


@pytest.mark.parametrize(
    ("change", "failed"),
    [
        ({}, []),
        ({"price_usd": None}, ["not_null_price_usd"]),
        ({"purchase_id": None}, ["not_null_purchase_id"]),
        ({"purchase_timestamp": None}, ["not_null_purchase_timestamp"]),
    ],
)
def test_purchases_rules(change: dict[str, object], failed: list[str]) -> None:
    contract = load_contract(SOURCES / "purchases.yaml")
    assert evaluate_rules(contract, {**PURCHASE, **change}) == failed


def test_zero_and_empty_values_are_not_null() -> None:
    contract = load_contract(SOURCES / "purchases.yaml")
    assert evaluate_rules(contract, {**PURCHASE, "price_usd": 0.0, "purchase_id": ""}) == []
