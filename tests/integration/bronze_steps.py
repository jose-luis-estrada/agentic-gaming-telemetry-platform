"""Run Bronze/gate steps in ONE Hive-enabled Spark process and print JSON results.

Used by test_bronze.py as a subprocess (the embedded Derby metastore allows one process).
Usage: python bronze_steps.py '{"lake_uri": ..., "bronze": db, "quarantine": db, "steps": [...]}'
Steps: "ingest:<source>", "gate:<source>", "stats:<source>".
"""

import json
import os
import sys
from collections import Counter
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from telemetry.contracts import load_contract
from telemetry.environment import build_spark, load_environment
from telemetry.ingestion.bronze import ingest
from telemetry.quality.gate import apply_gate

SOURCES = Path(__file__).resolve().parents[2] / "config" / "sources"
ID = {"player_events": "event_id", "purchases": "purchase_id"}


def main() -> None:
    cfg = json.loads(sys.argv[1])
    envt = load_environment("local", os.environ).model_copy(update={"lake_uri": cfg["lake_uri"]})
    spark = build_spark(envt, "bronze-steps")
    spark.sparkContext.setLogLevel("ERROR")
    out = []
    for step in cfg["steps"]:
        action, source = step.split(":")
        contract = load_contract(SOURCES / f"{source}.yaml")
        bronze, quarantine = f"{cfg['bronze']}.{source}", f"{cfg['quarantine']}.{source}"
        if action == "ingest":
            r = ingest(spark, contract, envt, cfg.get("run_id", "it"), database=cfg["bronze"])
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
