"""Source contracts (config/sources/*.yaml): spec section 5a."""

from pathlib import Path

import pytest
import yaml

from telemetry.contracts import ContractError, SourceContract, load_contract

SOURCES = Path(__file__).parents[2] / "config" / "sources"

PLAYER_EVENTS_COLUMNS = [
    "event_id",
    "player_id",
    "game_id",
    "event_type",
    "event_timestamp",
    "ingestion_timestamp",
    "producer_id",
    "source_sequence_number",
    "metadata",
    "stack_trace",
]
PURCHASES_COLUMNS = [
    "purchase_id",
    "player_id",
    "item_id",
    "item_category",
    "currency",
    "price_usd",
    "purchase_timestamp",
]


def test_player_events_contract_matches_spec() -> None:
    c = load_contract(SOURCES / "player_events.yaml")
    assert c.name == "player_events"
    assert [col.name for col in c.columns] == PLAYER_EVENTS_COLUMNS
    assert c.identity_key == ["event_id"]
    assert c.ordering == ["producer_id", "source_sequence_number"]
    assert c.partition_column == "event_date"
    assert c.dedup_window_hours == 72
    assert [(r.type, r.column) for r in c.row_rules] == [
        ("not_null", "event_id"),
        ("not_null", "event_timestamp"),
        ("not_null", "ingestion_timestamp"),  # Lead decision 2026-12-07: drives window and horizon
    ]


def test_purchases_contract_matches_spec() -> None:
    c = load_contract(SOURCES / "purchases.yaml")
    assert c.name == "purchases"
    assert [col.name for col in c.columns] == PURCHASES_COLUMNS
    assert c.identity_key == ["purchase_id"]
    assert c.ordering == ["purchase_timestamp"]
    assert c.partition_column == "event_date"
    assert c.dedup_window_hours is None
    assert [(r.type, r.column) for r in c.row_rules] == [
        ("not_null", "purchase_id"),
        ("not_null", "purchase_timestamp"),
        ("not_null", "price_usd"),
    ]


def test_rule_names_are_stable_for_quarantine() -> None:
    c = load_contract(SOURCES / "player_events.yaml")
    assert [r.name for r in c.row_rules] == [
        "not_null_event_id",
        "not_null_event_timestamp",
        "not_null_ingestion_timestamp",
    ]


@pytest.mark.parametrize("source", ["player_events", "purchases"])
def test_non_nullable_columns_are_exactly_the_not_null_rules(source: str) -> None:
    c = load_contract(SOURCES / f"{source}.yaml")
    assert {col.name for col in c.columns if not col.nullable} == {r.column for r in c.row_rules}


def _write(tmp_path: Path, change: dict[str, object], name: str = "player_events") -> Path:
    raw = yaml.safe_load((SOURCES / "player_events.yaml").read_text())
    raw.update(change)
    path = tmp_path / f"{name}.yaml"
    path.write_text(yaml.safe_dump(raw))
    return path


def _error(path: Path) -> str:
    with pytest.raises(ContractError) as exc:
        load_contract(path)
    return str(exc.value)


def test_unknown_rule_type_is_rejected(tmp_path: Path) -> None:
    path = _write(tmp_path, {"row_rules": [{"type": "is_positive", "column": "event_id"}]})
    msg = _error(path)
    assert str(path) in msg
    assert "row_rules.0.type" in msg
    assert "unknown rule type 'is_positive' (known: not_null)" in msg


def test_missing_identity_key_is_rejected(tmp_path: Path) -> None:
    raw = yaml.safe_load((SOURCES / "player_events.yaml").read_text())
    del raw["identity_key"]
    path = tmp_path / "player_events.yaml"
    path.write_text(yaml.safe_dump(raw))
    assert "identity_key: Field required" in _error(path)


def test_empty_identity_key_is_rejected(tmp_path: Path) -> None:
    msg = _error(_write(tmp_path, {"identity_key": []}))
    assert "identity_key" in msg and "at least 1 item" in msg


def test_identity_key_must_name_a_declared_column(tmp_path: Path) -> None:
    msg = _error(_write(tmp_path, {"identity_key": ["evt_id"]}))
    assert "identity_key names undeclared column 'evt_id'" in msg


def test_rule_on_undeclared_column_is_rejected(tmp_path: Path) -> None:
    msg = _error(_write(tmp_path, {"row_rules": [{"type": "not_null", "column": "nope"}]}))
    assert "row_rules names undeclared column 'nope'" in msg


def test_nullable_must_agree_with_not_null_rules(tmp_path: Path) -> None:
    rules = [{"type": "not_null", "column": c} for c in ("event_id", "ingestion_timestamp")]
    msg = _error(_write(tmp_path, {"row_rules": rules}))
    assert "event_timestamp is nullable: false but has no not_null rule" in msg


def test_unknown_column_type_is_rejected(tmp_path: Path) -> None:
    raw = yaml.safe_load((SOURCES / "player_events.yaml").read_text())
    raw["columns"][0]["type"] = "uuid"
    path = tmp_path / "player_events.yaml"
    path.write_text(yaml.safe_dump(raw))
    assert "columns.0.type" in _error(path)


def test_unknown_top_level_key_is_rejected(tmp_path: Path) -> None:
    assert "identity_keys: Extra inputs are not permitted" in _error(
        _write(tmp_path, {"identity_keys": ["event_id"]})
    )


def test_name_must_match_file_name(tmp_path: Path) -> None:
    msg = _error(_write(tmp_path, {}, name="purchases"))
    assert "name 'player_events' does not match file name 'purchases'" in msg


def test_missing_file_is_a_contract_error(tmp_path: Path) -> None:
    assert "no such contract" in _error(tmp_path / "absent.yaml")


def test_contract_is_immutable() -> None:
    c = load_contract(SOURCES / "purchases.yaml")
    assert isinstance(c, SourceContract)
    with pytest.raises(ValueError):
        c.name = "x"  # type: ignore[misc]


@pytest.mark.parametrize("hours", [0, -1])
def test_dedup_window_must_be_positive(tmp_path: Path, hours: int) -> None:
    assert "dedup_window_hours" in _error(_write(tmp_path, {"dedup_window_hours": hours}))


def test_unreadable_contract_path_is_a_contract_error(tmp_path: Path) -> None:
    (tmp_path / "dir.yaml").mkdir()
    assert "cannot read contract" in _error(tmp_path / "dir.yaml")
