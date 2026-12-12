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
        ["pipeline"],
        ["pipeline", "--profile", "huge"],
        ["--prefix", "Bad-1", "reconcile"],
        ["--prefix", "", "reconcile"],
        ["--prefix", "../x", "reconcile"],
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


CREDS = {"AWS_ACCESS_KEY_ID": "a", "AWS_SECRET_ACCESS_KEY": "b"}


def test_reconcile_and_pipeline_parse() -> None:
    assert parse_args(["reconcile"]).command == "reconcile"
    args = parse_args(["--prefix", "e2e_ab12", "pipeline", "--profile", "tiny"])
    assert (args.command, args.profile, args.prefix) == ("pipeline", "tiny", "e2e_ab12")
    assert len(args.run_id) == 32
    assert parse_args(["reconcile"]).prefix is None


def test_a_prefix_moves_the_lake_and_the_databases() -> None:
    """Lead D5: a prefixed run never reaches the canonical landing or tables."""
    from telemetry.cli import isolate
    from telemetry.environment import load_environment

    envt = load_environment("local", CREDS)
    assert isolate(envt, None) == (envt, "")
    moved, db_prefix = isolate(envt, "e2e_ab12")
    assert (moved.lake_uri, db_prefix) == ("s3a://lake/_it/e2e_ab12", "e2e_ab12_")
    assert moved.bucket == envt.bucket


def _no_storage_check(monkeypatch: pytest.MonkeyPatch) -> None:
    import telemetry.environment as environment

    for key, value in CREDS.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(environment, "check_storage", lambda _: None)


def test_pipeline_runs_the_planned_stages_under_the_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    from contextlib import contextmanager

    import telemetry.pipeline as pipeline
    from telemetry.cli import main

    _no_storage_check(monkeypatch)
    events: list[str] = []

    @contextmanager
    def lock():  # type: ignore[no-untyped-def]
        events.append("locked")
        yield 99
        events.append("released")

    def run(stages: list[pipeline.Stage], runner: object) -> int:
        events.append(f"{len(stages)} stages, last {stages[-1].name}")
        return 4

    def run_subprocess(stage: pipeline.Stage, pass_fds: tuple[int, ...]) -> int:
        events.append(f"{stage.name} keeps fds {pass_fds}")
        return 0

    monkeypatch.setattr(pipeline, "single_writer", lock)
    monkeypatch.setattr(pipeline, "run", run)
    monkeypatch.setattr(pipeline, "run_subprocess", run_subprocess)
    assert main(["pipeline", "--profile", "tiny"]) == 4
    assert events == ["locked", "8 stages, last reconcile", "released"]
    monkeypatch.setattr(pipeline, "run", lambda stages, runner: runner(stages[0]))
    events.clear()
    main(["pipeline", "--profile", "tiny"])
    assert events == ["locked", "generate keeps fds (99,)", "released"]


def test_a_busy_writer_fails_without_running_a_stage(monkeypatch: pytest.MonkeyPatch) -> None:
    from contextlib import contextmanager

    import telemetry.pipeline as pipeline
    from telemetry.cli import main

    _no_storage_check(monkeypatch)

    @contextmanager
    def busy():  # type: ignore[no-untyped-def]
        raise pipeline.WriterBusy("another pipeline run holds /metastore/pipeline.lock")
        yield

    def run(*_: object) -> int:
        raise AssertionError("no stage may run while another writer holds the lock")

    monkeypatch.setattr(pipeline, "single_writer", busy)
    monkeypatch.setattr(pipeline, "run", run)
    assert main(["pipeline", "--profile", "tiny"]) == 1


@pytest.mark.parametrize(("ok", "code"), [(True, 0), (False, 1)])
def test_reconcile_logs_every_check_and_fails_on_any_mismatch(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], ok: bool, code: int
) -> None:
    import json

    import telemetry.environment as environment
    import telemetry.reconcile as reconcile
    from telemetry.cli import main
    from telemetry.reconcile.checks import CheckResult

    _no_storage_check(monkeypatch)
    seen: dict[str, object] = {}

    class FakeSpark:
        def stop(self) -> None:
            seen["stopped"] = True

    monkeypatch.setattr(environment, "build_spark", lambda *_: FakeSpark())
    monkeypatch.setattr(
        reconcile, "load_truth", lambda envt: seen.setdefault("lake", envt.lake_uri)
    )

    def fake(spark: object, truth: object, db_prefix: str) -> list[CheckResult]:
        seen["db_prefix"] = db_prefix
        return [CheckResult("a", 1, 1, True), CheckResult("b", 2, 2 if ok else 3, ok)]

    monkeypatch.setattr(reconcile, "reconcile", fake)
    assert main(["--prefix", "e2e_x", "reconcile"]) == code
    lines = [json.loads(x) for x in capsys.readouterr().err.splitlines()]
    checks = [x for x in lines if x.get("name") in ("a", "b")]
    assert [(x["name"], x["ok"]) for x in checks] == [("a", True), ("b", ok)]
    assert seen == {"lake": "s3a://lake/_it/e2e_x", "db_prefix": "e2e_x_", "stopped": True}


def test_reconcile_without_a_usable_manifest_fails_with_one_error_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import json

    import telemetry.reconcile as reconcile
    from telemetry.cli import main

    _no_storage_check(monkeypatch)

    def unavailable(_: object) -> None:
        raise reconcile.TruthUnavailable("_manifest.json is unreadable (late_after_close: missing)")

    monkeypatch.setattr(reconcile, "load_truth", unavailable)
    assert main(["reconcile"]) == 1
    [line] = [json.loads(x) for x in capsys.readouterr().err.splitlines()]
    assert line["level"] == "ERROR" and "late_after_close" in line["message"]
