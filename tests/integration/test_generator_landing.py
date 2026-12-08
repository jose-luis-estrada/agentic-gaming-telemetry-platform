"""Generated landing on SeaweedFS is readable by Spark exactly as the ground truth says."""

import json
import os
from datetime import date, timedelta

from pyarrow import fs
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from telemetry.generator import MANIFEST, generate
from telemetry.generator.profiles import load_profile
from telemetry.generator.writer import FileSystemWriter


def _s3() -> fs.S3FileSystem:
    return fs.S3FileSystem(
        endpoint_override="seaweedfs:8333",
        scheme="http",
        access_key=os.environ["AWS_ACCESS_KEY_ID"],
        secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )


def test_tiny_landing_on_seaweedfs_reads_in_spark(spark: SparkSession, run_prefix: str) -> None:
    s3, root = _s3(), f"{run_prefix.removeprefix('s3a://')}/landing"
    truth = generate(load_profile("tiny"), FileSystemWriter(s3, root))

    with s3.open_input_stream(f"{root}/{MANIFEST}") as f:
        assert json.loads(f.read())["landed_rows"] == truth.landed_rows

    events = spark.read.parquet(f"{run_prefix}/landing/player_events")
    types = {f.name: f.dataType for f in events.schema.fields}
    assert types["event_date"] == T.DateType()  # partition discovery from event_date=...
    assert types["event_timestamp"] == T.TimestampType()
    assert types["game_id"] == T.IntegerType()
    assert types["source_sequence_number"] == T.LongType()
    stats = events.agg(
        F.count("*").alias("rows"),
        F.countDistinct("event_id").alias("distinct"),
        F.sum(F.col("event_timestamp").isNull().cast("int")).alias("invalid"),
    ).first()
    assert stats is not None
    assert (stats["rows"], stats["distinct"], stats["invalid"]) == (
        truth.landed_rows,
        truth.distinct_events,
        truth.invalid_rows,
    )
    by_date = {
        str(r["event_date"]): r["count"] for r in events.groupBy("event_date").count().collect()
    }
    assert by_date == truth.landed_rows_by_date
    days = {str(date(2026, 1, 1) + timedelta(days=i)) for i in range(7)}
    assert set(by_date) == days

    purchases = spark.read.parquet(f"{run_prefix}/landing/purchases")
    assert purchases.count() == truth.purchases_rows
    assert dict(purchases.schema.fields[-1].jsonValue()) == {
        "name": "event_date",
        "type": "date",
        "nullable": True,
        "metadata": {},
    }

    # Row position per file (decision D3) works on generated files too.
    pos = events.select(
        F.col("_metadata.file_path").alias("f"), F.col("_metadata.row_index").alias("i")
    )
    assert pos.distinct().count() == truth.landed_rows
