"""Run Bronze/gate steps in ONE Hive-enabled Spark process and print JSON results.

Used by test_bronze.py as a subprocess (the embedded Derby metastore allows one process).
Usage: python bronze_steps.py '{"lake_uri": ..., "bronze": db, "quarantine": db, "steps": [...]}'
Steps: "ingest:<source>[@<iso time>]", "gate:<source>", "stats:<source>",
"silver:<source>" (needs "silver"), "gold:<model>", "sum:<model>.<column>"
(need "gold").
"""

import json
import os
import subprocess
import sys
from collections import Counter
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from telemetry.contracts import load_contract
from telemetry.environment import build_spark, load_environment
from telemetry.ingestion.bronze import ClockNotAdvanced, ingest
from telemetry.quality.gate import apply_gate

SOURCES = Path(__file__).resolve().parents[2] / "config" / "sources"
ID = {"player_events": "event_id", "purchases": "purchase_id"}


def run_steps(cfg: Mapping[str, object]) -> dict[str, dict[str, Any]]:
    """Run this script in a subprocess; results keyed by step (repeats get #2, #3...)."""
    proc = subprocess.run(
        [sys.executable, __file__, json.dumps(cfg)], capture_output=True, text=True, check=False
    )
    assert proc.returncode == 0, proc.stderr[-3000:]
    line = next(x for x in proc.stdout.splitlines() if x.startswith("RESULT "))
    keyed: dict[str, dict[str, Any]] = {}
    for r in json.loads(line.removeprefix("RESULT ")):
        key, n = r["step"], 2
        while key in keyed:
            key, n = f"{r['step']}#{n}", n + 1
        keyed[key] = r
    return keyed


def main() -> None:
    cfg = json.loads(sys.argv[1])
    envt = load_environment("local", os.environ).model_copy(update={"lake_uri": cfg["lake_uri"]})
    spark = build_spark(envt, "bronze-steps")
    spark.sparkContext.setLogLevel("ERROR")
    out = []
    for step in cfg["steps"]:
        action, _, rest = step.partition(":")
        source, _, at = rest.partition("@")
        if action == "sum":  # "sum:<gold model>.<column>"
            model, _, column = source.partition(".")
            value = spark.table(f"{cfg['gold']}.{model}").agg(F.sum(column)).collect()[0][0]
            out.append({"step": step, "value": value})
            continue
        if action == "gold":
            gold = spark.table(f"{cfg['gold']}.{source}")
            cols = [c for c in gold.columns if not c.startswith("_dbt")]
            files: dict[str, list[str]] = {}
            for fr in gold.select("event_date", "_metadata.file_path").distinct().collect():
                files.setdefault(str(fr[0]), []).append(fr[1].rsplit("/", 1)[1])
            out.append(
                {
                    "step": step,
                    "rows": gold.count(),
                    "checksum": gold.agg(F.sum(F.xxhash64(*cols))).collect()[0][0],
                    "files_by_date": {d: sorted(f) for d, f in sorted(files.items())},
                    "sample": [
                        [str(v) if not isinstance(v, int | float | str) else v for v in row]
                        for row in gold.select(*cfg.get("gold_cols", {}).get(source, cols))
                        .orderBy(*cfg.get("gold_cols", {}).get(source, cols))
                        .limit(100)
                        .collect()
                    ],
                }
            )
            continue
        contract = load_contract(SOURCES / f"{source}.yaml")
        bronze, quarantine = f"{cfg['bronze']}.{source}", f"{cfg['quarantine']}.{source}"
        if action == "ingest":
            now = datetime.fromisoformat(at) if at else None
            try:
                r = ingest(
                    spark, contract, envt, cfg.get("run_id", "it"), database=cfg["bronze"], now=now
                )
            except ClockNotAdvanced as exc:
                out.append({"step": step, "error": str(exc)})
                continue
            out.append({"step": step, "files_new": r.files_new, "rows_appended": r.rows_appended})
        elif action == "gate":
            g = apply_gate(
                spark,
                contract,
                cfg.get("run_id", "it"),
                bronze_database=cfg["bronze"],
                quarantine_database=cfg["quarantine"],
            )
            out.append({"step": step, "checked": g.checked, "rejected": g.rejected})
        elif action == "silver":
            s = spark.table(f"{cfg['silver']}.silver_{source}")
            grain = ["event_id", "dedup_group"] if source == "player_events" else ["purchase_id"]
            cols = [c for c in s.columns if not c.startswith("_dbt")]
            out.append(
                {
                    "step": step,
                    "rows": s.count(),
                    "grain_keys": s.select(*grain).distinct().count(),
                    "checksum": s.agg(F.sum(F.xxhash64(*cols))).collect()[0][0],
                    "sample": [
                        [
                            *(r[g] for g in grain),
                            r["_source_file"].rsplit("/", 1)[1],
                            r["_source_row"],
                        ]
                        for r in s.orderBy(*grain).limit(100).collect()
                    ],
                }
            )
        else:
            b = spark.table(bronze)
            q = spark.table(quarantine) if spark.catalog.tableExists(quarantine) else None
            clean = (
                b.join(q, ["_source_file", "_source_row"], "left_anti").count() if q else b.count()
            )
            rows = q.orderBy("_source_file", "_source_row").limit(100).collect() if q else []
            out.append(
                {
                    "step": step,
                    "bronze_rows": b.count(),
                    "bronze_keys": b.select("_source_file", "_source_row").distinct().count(),
                    "bronze_files": b.select("_source_file").distinct().count(),
                    "bronze_min_row": b.agg(F.min("_source_row")).collect()[0][0],
                    "bronze_versions": DeltaTable.forName(spark, bronze).history().count(),
                    "bronze_by_date": {
                        str(r[0]): r[1] for r in b.groupBy("event_date").count().collect()
                    },
                    "quarantine_rows": q.count() if q else 0,
                    "quarantine_keys": q.select("_source_file", "_source_row").distinct().count()
                    if q
                    else 0,
                    "clean_rows": clean,
                    "rules": dict(
                        Counter(r["_reject_rule"] for r in q.select("_reject_rule").collect())
                    )
                    if q
                    else {},
                    "rejects": [
                        [
                            r["_source_file"].rsplit("/", 1)[1],
                            r["_source_row"],
                            r["_reject_rule"],
                            r[ID[source]],
                        ]
                        for r in rows
                    ],
                }
            )
    spark.stop()
    print("RESULT " + json.dumps(out))


if __name__ == "__main__":
    main()
