"""Pipeline stages: python -m telemetry.cli {generate,ingest,gate} (reconcile: Task 8)."""

import argparse
import logging
import os
import sys
import uuid
from pathlib import Path

from telemetry.contracts import load_contract
from telemetry.logging import configure_logging

SOURCES = Path(__file__).resolve().parents[2] / "config" / "sources"
log = logging.getLogger("telemetry.cli")


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="telemetry.cli")
    parser.add_argument("--env", default="local", help="config/environments/<env>.yaml")
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate", help="write a landing and its manifest")
    generate.add_argument("--profile", required=True, choices=["tiny", "dev"])
    for name in ("ingest", "gate"):
        stage = commands.add_parser(name)
        stage.add_argument("--source", required=True, choices=["player_events", "purchases"])
        stage.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)
    if getattr(args, "run_id", "") is None:
        args.run_id = uuid.uuid4().hex
    return args


def setup_logging() -> None:
    """JSON lines at INFO; py4j logs every gateway connection at INFO, which buries results."""
    configure_logging("INFO")
    logging.getLogger("py4j").setLevel(logging.WARNING)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    setup_logging()
    from telemetry.environment import build_spark, check_storage, load_environment, s3_filesystem

    envt = load_environment(args.env, os.environ)
    check_storage(envt)  # fail fast, naming endpoint and bucket (Review Focus 5)
    extra = {"stage": args.command, "run_id": getattr(args, "run_id", None)}

    if args.command == "generate":
        from telemetry.generator import generate
        from telemetry.generator.profiles import load_profile
        from telemetry.generator.writer import FileSystemWriter

        landing = f"{envt.lake_uri.partition('://')[2]}/landing"
        truth = generate(load_profile(args.profile), FileSystemWriter(s3_filesystem(envt), landing))
        log.info("generated %s", truth.model_dump_json(), extra=extra)
        return 0

    contract = load_contract(SOURCES / f"{args.source}.yaml")
    spark = build_spark(envt, f"telemetry-{args.command}-{args.source}")
    try:
        if args.command == "ingest":
            from telemetry.ingestion.bronze import ingest

            result: object = ingest(spark, contract, envt, args.run_id)
        else:
            from telemetry.quality.gate import apply_gate

            result = apply_gate(spark, contract, args.run_id)
        log.info("%s %s: %s", args.command, args.source, result, extra=extra)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
