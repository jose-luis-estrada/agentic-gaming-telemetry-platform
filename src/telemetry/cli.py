"""Pipeline stages: python -m telemetry.cli {generate,ingest,gate,reconcile,pipeline}.

`--prefix NAME` isolates a run for tests (Lead D5): the lake moves to `<lake_uri>/_it/NAME` and
the databases to `NAME_bronze`, `NAME_quarantine`, `NAME_silver`, `NAME_gold`, so the canonical
landing and tables are never touched.
"""

import argparse
import logging
import os
import re
import sys
import uuid
from pathlib import Path
from typing import TYPE_CHECKING

from telemetry.contracts import load_contract
from telemetry.logging import configure_logging

if TYPE_CHECKING:
    from telemetry.environment import Environment

SOURCES = Path(__file__).resolve().parents[2] / "config" / "sources"
PREFIX = re.compile(r"[a-z][a-z0-9_]{0,39}")
log = logging.getLogger("telemetry.cli")


def _prefix(value: str) -> str:
    if not PREFIX.fullmatch(value):
        raise argparse.ArgumentTypeError(f"{value!r}: use lowercase letters, digits and _")
    return value


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="telemetry.cli")
    parser.add_argument("--env", default="local", help="config/environments/<env>.yaml")
    parser.add_argument("--prefix", type=_prefix, default=None, help="isolate a test run")
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate", help="write a landing and its manifest")
    generate.add_argument("--profile", required=True, choices=["tiny", "dev"])
    for name in ("ingest", "gate"):
        stage = commands.add_parser(name)
        stage.add_argument("--source", required=True, choices=["player_events", "purchases"])
        stage.add_argument("--run-id", default=None)
    commands.add_parser("reconcile", help="check every layer against the landing manifest")
    pipeline = commands.add_parser("pipeline", help="every stage in order, one writer at a time")
    pipeline.add_argument("--profile", required=True, choices=["tiny", "dev"])
    pipeline.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)
    if getattr(args, "run_id", "") is None:
        args.run_id = uuid.uuid4().hex
    return args


def isolate(envt: "Environment", prefix: str | None) -> tuple["Environment", str]:
    """The environment and database prefix of a run; unchanged without a prefix."""
    if not prefix:
        return envt, ""
    lake = f"{envt.lake_uri.rstrip('/')}/_it/{prefix}"
    return envt.model_copy(update={"lake_uri": lake}), f"{prefix}_"


def setup_logging() -> None:
    """JSON lines at INFO; py4j logs every gateway connection at INFO, which buries results."""
    configure_logging("INFO")
    logging.getLogger("py4j").setLevel(logging.WARNING)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    setup_logging()
    from telemetry.environment import build_spark, check_storage, load_environment
    from telemetry.generator import LandingConflict
    from telemetry.pipeline import WriterBusy

    envt, db_prefix = isolate(load_environment(args.env, os.environ), args.prefix)
    check_storage(envt)  # fail fast, naming endpoint and bucket (Review Focus 5)
    extra = {"stage": args.command, "run_id": getattr(args, "run_id", None)}

    try:
        if args.command == "pipeline":
            from telemetry import pipeline

            stages = pipeline.plan(
                args.profile,
                env=args.env,
                dbt_target=envt.dbt_target,
                prefix=args.prefix,
                run_id=args.run_id,
            )
            with pipeline.single_writer() as lock_fd:
                return pipeline.run(
                    stages, lambda stage: pipeline.run_subprocess(stage, pass_fds=(lock_fd,))
                )

        if args.command == "generate":
            from telemetry.generator import generate_landing
            from telemetry.generator.profiles import load_profile
            from telemetry.generator.writer import landing_writer

            truth, generated = generate_landing(load_profile(args.profile), landing_writer(envt))
            what = "generated" if generated else "landing already complete, skipped"
            log.info("%s %s", what, truth.model_dump_json(), extra=extra)
            return 0
    except (LandingConflict, WriterBusy) as exc:
        log.error("%s", exc, extra=extra)
        return 1

    if args.command == "reconcile":
        from telemetry import reconcile

        try:
            truth = reconcile.load_truth(envt)
        except reconcile.TruthUnavailable as exc:
            log.error("%s", exc, extra=extra)
            return 1
        spark = build_spark(envt, "telemetry-reconcile")
        try:
            results = reconcile.reconcile(spark, truth, db_prefix)
        finally:
            spark.stop()
        for r in results:
            status = "ok" if r.ok else "FAILED"
            log.info("check %s %s", r.name, status, extra={**extra, "fields": r._asdict()})
        bad = reconcile.failed(results)
        if bad:
            log.error("reconcile failed: %s", ", ".join(r.name for r in bad), extra=extra)
            return 1
        log.info("reconcile passed: %d checks", len(results), extra=extra)
        return 0

    contract = load_contract(SOURCES / f"{args.source}.yaml")
    spark = build_spark(envt, f"telemetry-{args.command}-{args.source}")
    try:
        if args.command == "ingest":
            from telemetry.ingestion.bronze import ingest

            result: object = ingest(
                spark, contract, envt, args.run_id, database=f"{db_prefix}bronze"
            )
        else:
            from telemetry.quality.gate import apply_gate

            result = apply_gate(
                spark,
                contract,
                args.run_id,
                bronze_database=f"{db_prefix}bronze",
                quarantine_database=f"{db_prefix}quarantine",
            )
        log.info("%s %s: %s", args.command, args.source, result, extra=extra)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
