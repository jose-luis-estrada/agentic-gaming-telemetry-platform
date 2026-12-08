"""D5 compatibility: dbt-core 1.11.17 + dbt-spark 1.11.1 (session) on Spark 3.5.3 / Delta 3.3.2.

Two `dbt build` runs over Delta sources prove incremental `merge` and `insert_overwrite`
(dynamic partition overwrite) by exact row contents and counts (multisets, so duplicates fail).
"""

import json
import os
import subprocess
import uuid
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

pytestmark = pytest.mark.integration

PROJECT = Path(__file__).parent / "dbt_compat"


def _dbt_build(tmp: Path, schema: str, dbt_vars: dict[str, object]) -> None:
    # dbt session mode starts its own Spark (with Hive/Derby) in this subprocess.
    subprocess.run(
        [
            "dbt",
            "build",
            "--project-dir",
            str(PROJECT),
            "--profiles-dir",
            str(PROJECT),
            "--target-path",
            str(tmp / "target"),
            "--log-path",
            str(tmp / "logs"),
            "--vars",
            json.dumps(dbt_vars),
        ],
        check=True,
        env={**os.environ, "DBT_COMPAT_SCHEMA": schema},
    )


def _rows(spark: SparkSession, path: str, *cols: str) -> list[tuple[object, ...]]:
    """All rows, sorted: a duplicate row makes the comparison fail (a set would hide it)."""
    rows = spark.read.format("delta").load(path).select(*cols).collect()
    return sorted(tuple(r) for r in rows)


def test_merge_and_insert_overwrite_across_two_runs(
    spark: SparkSession, run_prefix: str, tmp_path: Path
) -> None:
    src, parts, root = f"{run_prefix}/src", f"{run_prefix}/parts", f"{run_prefix}/models"
    schema = f"compat_{uuid.uuid4().hex[:12]}"
    dbt_vars: dict[str, object] = {"src": src, "src_parts": parts, "root": root}

    # Run 1: ids 1-100 'a' (batch 1); partitions 1-3 with 10 rows 'a' each.
    spark.range(1, 101).select("id", F.lit("a").alias("v"), F.lit(1).alias("batch")).write.format(
        "delta"
    ).save(src)
    spark.range(1, 4).crossJoin(spark.range(10).withColumnRenamed("id", "i")).select(
        (F.col("id") * 100 + F.col("i")).alias("id"), F.lit("a").alias("v"), F.col("id").alias("p")
    ).write.format("delta").partitionBy("p").save(parts)
    (PROJECT / ".user.yml").unlink(missing_ok=True)  # a stale cookie must not fail the check below
    _dbt_build(tmp_path, schema, {**dbt_vars, "batch": 1})

    assert _rows(spark, f"{root}/inc_merge", "id", "v") == [(i, "a") for i in range(1, 101)]
    run1_parts = sorted((p * 100 + i, "a", p) for p in (1, 2, 3) for i in range(10))
    assert _rows(spark, f"{root}/inc_overwrite", "id", "v", "p") == run1_parts

    # Run 2: batch 2 updates ids 51-100 and inserts 101-150; partition 2 is replaced by 5 rows.
    spark.range(51, 151).select("id", F.lit("b").alias("v"), F.lit(2).alias("batch")).write.format(
        "delta"
    ).mode("append").save(src)
    spark.range(5).select(
        (F.col("id") + 200).alias("id"), F.lit("b").alias("v"), F.lit(2).cast("long").alias("p")
    ).write.format("delta").mode("overwrite").option("replaceWhere", "p = 2").save(parts)
    _dbt_build(tmp_path, schema, {**dbt_vars, "batch": 2})

    expected_merge = [(i, "a") for i in range(1, 51)] + [(i, "b") for i in range(51, 151)]
    assert _rows(spark, f"{root}/inc_merge", "id", "v") == expected_merge
    merge_ops = [
        r["operation"] for r in DeltaTable.forPath(spark, f"{root}/inc_merge").history().collect()
    ]
    assert merge_ops[0] == "MERGE"

    expected_parts = sorted(
        [(100 + i, "a", 1) for i in range(10)]
        + [(200 + i, "b", 2) for i in range(5)]
        + [(300 + i, "a", 3) for i in range(10)]
    )
    assert _rows(spark, f"{root}/inc_overwrite", "id", "v", "p") == expected_parts
    assert len(expected_merge) == 150 and len(expected_parts) == 25

    # dbt anonymous usage tracking must be off: it writes this cookie only when tracking is on.
    assert not (PROJECT / ".user.yml").exists()
