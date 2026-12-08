"""Stack smoke tests: Delta on SeaweedFS, the Derby metastore, and pyarrow-written parquet."""

import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from delta.tables import DeltaTable
from pyarrow import fs
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

pytestmark = pytest.mark.integration


def test_delta_write_read_merge(spark: SparkSession, run_prefix: str) -> None:
    path = f"{run_prefix}/delta"
    spark.range(1000).withColumn("v", F.lit("a")).write.format("delta").save(path)
    assert spark.read.format("delta").load(path).count() == 1000

    updates = spark.range(500, 1500).withColumn("v", F.lit("b"))
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(updates.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    df = spark.read.format("delta").load(path)
    assert df.count() == 1500
    counts = {r["v"]: r["count"] for r in df.groupBy("v").count().collect()}
    assert counts == {"a": 500, "b": 1000}
    ops = [r["operation"] for r in DeltaTable.forPath(spark, path).history().collect()]
    assert ops == ["MERGE", "WRITE"]


HIVE_SCRIPT = """
import sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName(sys.argv[1]).enableHiveSupport().getOrCreate()
table, action = sys.argv[2], sys.argv[1]
if action == "create":
    spark.range(42).write.format("delta").saveAsTable(table)
else:
    print("COUNT", spark.table(table).count())
spark.stop()
"""


def test_hive_table_visible_from_a_second_process() -> None:
    table = f"default.smoke_{uuid.uuid4().hex[:12]}"
    for action in ("create", "read"):  # sequential: embedded Derby allows one process at a time
        proc = subprocess.run(
            [sys.executable, "-c", HIVE_SCRIPT, action, table],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr[-2000:]
    assert "COUNT 42" in proc.stdout


def _s3() -> fs.S3FileSystem:
    return fs.S3FileSystem(
        endpoint_override="seaweedfs:8333",
        scheme="http",
        access_key=os.environ["AWS_ACCESS_KEY_ID"],
        secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )


def test_spark_reads_pyarrow_parquet_with_row_index(spark: SparkSession, run_prefix: str) -> None:
    base = datetime(2026, 1, 1, tzinfo=UTC)
    n = 10_000
    table = pa.table(
        {
            "seq": pa.array(range(n), pa.int64()),
            "event_id": pa.array([f"e{i}" for i in range(n)], pa.string()),
            "price_usd": pa.array(
                [None if i % 7 == 0 else i / 100 for i in range(n)], pa.float64()
            ),
            "event_timestamp": pa.array(
                [base + timedelta(seconds=i) for i in range(n)], pa.timestamp("us", tz="UTC")
            ),
        }
    )
    key = run_prefix.removeprefix("s3a://")
    for name in ("a", "b"):  # two files: row_index restarts at 0 in each
        pq.write_table(table, f"{key}/{name}.parquet", filesystem=_s3(), row_group_size=3_000)

    # Small splits force several tasks per file: row_index must stay file-relative (D3).
    spark.conf.set("spark.sql.files.maxPartitionBytes", "16k")
    try:
        df = spark.read.parquet(run_prefix).select(
            "*",
            F.col("_metadata.file_path").alias("file"),
            F.col("_metadata.row_index").alias("pos"),
            F.spark_partition_id().alias("task"),
        )
        rows = df.collect()
    finally:
        spark.conf.unset("spark.sql.files.maxPartitionBytes")  # back to the default

    assert len(rows) == 2 * n
    assert {r["file"].rsplit("/", 1)[-1] for r in rows} == {"a.parquet", "b.parquet"}
    assert len({(r["file"], r["pos"]) for r in rows}) == 2 * n
    for name in ("a.parquet", "b.parquet"):  # each file really is read by several tasks
        assert len({r["task"] for r in rows if r["file"].endswith("/" + name)}) >= 2
    for r in rows:  # every value, not a sample
        i = r["seq"]
        assert r["pos"] == i
        assert r["event_id"] == f"e{i}"
        assert r["price_usd"] == (None if i % 7 == 0 else pytest.approx(i / 100))
        # Spark returns naive local-time datetimes; naive .timestamp() uses the same zone.
        assert r["event_timestamp"].timestamp() == (base + timedelta(seconds=i)).timestamp()
