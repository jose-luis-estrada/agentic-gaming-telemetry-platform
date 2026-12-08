"""CLI argument handling (plan Task 5)."""

import pytest

from telemetry.cli import parse_args


def test_generate_takes_a_profile() -> None:
    args = parse_args(["generate", "--profile", "tiny"])
    assert (args.command, args.profile, args.env) == ("generate", "tiny", "local")


@pytest.mark.parametrize("command", ["ingest", "gate"])
def test_ingest_and_gate_take_a_source_and_a_run_id(command: str) -> None:
    args = parse_args([command, "--source", "purchases", "--run-id", "r-1"])
    assert (args.command, args.source, args.run_id) == (command, "purchases", "r-1")
    generated = parse_args([command, "--source", "player_events"]).run_id
    assert (
        len(generated) == 32 and generated != parse_args([command, "--source", "purchases"]).run_id
    )


@pytest.mark.parametrize(
    "argv",
    [
        ["generate", "--profile", "huge"],
        ["ingest", "--source", "refunds"],
        ["ingest"],
        ["reconcile"],
    ],
)
def test_invalid_arguments_exit(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        parse_args(argv)


def test_stage_logging_hides_py4j_chatter() -> None:
    import logging

    from telemetry.cli import setup_logging

    setup_logging()
    assert logging.getLogger("py4j").getEffectiveLevel() == logging.WARNING
    assert logging.getLogger("telemetry.cli").getEffectiveLevel() == logging.INFO
