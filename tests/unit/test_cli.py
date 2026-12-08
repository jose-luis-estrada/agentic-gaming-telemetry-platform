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


def test_storage_is_checked_before_any_spark_session(monkeypatch: pytest.MonkeyPatch) -> None:
    import telemetry.environment as environment
    from telemetry.cli import main
    from telemetry.environment import StorageUnavailable

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "a")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "b")

    def unavailable(_: object) -> None:
        raise StorageUnavailable("bucket missing (endpoint http://seaweedfs:8333, bucket 'lake')")

    def no_spark(*_: object) -> None:
        raise AssertionError("build_spark must not run when storage is unavailable")

    monkeypatch.setattr(environment, "check_storage", unavailable)
    monkeypatch.setattr(environment, "build_spark", no_spark)
    with pytest.raises(StorageUnavailable, match="bucket missing"):
        main(["ingest", "--source", "player_events"])
