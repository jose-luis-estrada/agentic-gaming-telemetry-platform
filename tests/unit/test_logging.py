"""Structured JSON logging (spec section 6): one JSON object per line."""

import json
import logging
from datetime import datetime

import pytest

from telemetry.logging import configure_logging


def _lines(err: str) -> list[dict[str, object]]:
    return [json.loads(line) for line in err.splitlines()]


def test_each_record_is_one_json_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    log = logging.getLogger("telemetry.test")
    log.info("ingested %d rows", 5, extra={"stage": "bronze", "run_id": "r-1"})
    log.debug("hidden")
    [line] = _lines(capsys.readouterr().err)
    assert line["level"] == "INFO"
    assert line["stage"] == "bronze"
    assert line["run_id"] == "r-1"
    assert line["message"] == "ingested 5 rows"
    assert line["logger"] == "telemetry.test"
    assert datetime.fromisoformat(str(line["ts"])).utcoffset() is not None


def test_stage_and_run_id_are_null_when_not_given(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    logging.getLogger("x").warning('quote " and\nnewline')
    [line] = _lines(capsys.readouterr().err)
    assert line["stage"] is None and line["run_id"] is None
    assert line["message"] == 'quote " and\nnewline'


def test_exception_is_included(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        logging.getLogger("x").exception("failed", extra={"stage": "gold", "run_id": "r"})
    [line] = _lines(capsys.readouterr().err)
    assert "RuntimeError: boom" in str(line["exc"])


def test_reconfiguring_does_not_duplicate_lines(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    configure_logging("info")
    logging.getLogger("x").info("once")
    assert len(_lines(capsys.readouterr().err)) == 1


def test_unknown_level_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown log level 'LOUD'"):
        configure_logging("LOUD")


def test_structured_fields_are_merged_into_the_line(capsys: pytest.CaptureFixture[str]) -> None:
    """Reconcile and the pipeline log machine-readable results (plan Task 8)."""
    configure_logging("INFO")
    fields = {"name": "bronze_player_events", "expected": 5, "actual": 5, "ok": True}
    logging.getLogger("x").info("check", extra={"stage": "reconcile", "fields": fields})
    [line] = _lines(capsys.readouterr().err)
    assert {k: line[k] for k in fields} == fields
    assert line["stage"] == "reconcile" and "fields" not in line
