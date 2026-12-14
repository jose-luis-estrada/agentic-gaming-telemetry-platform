"""Generated landing on SeaweedFS is readable by Spark exactly as the ground truth says."""

import json
import os
from datetime import date, timedelta

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from telemetry.environment import load_environment
from telemetry.generator import MANIFEST, MARKER, generate, generate_landing
from telemetry.generator.profiles import load_profile
from telemetry.generator.writer import FileSystemWriter, landing_writer


def _writer(run_prefix: str) -> FileSystemWriter:
    """The environment's own landing writer, moved under the test prefix (PR #10 Minor 7)."""
    envt = load_environment("local", os.environ).model_copy(update={"lake_uri": run_prefix})
    return landing_writer(envt)


def test_tiny_landing_on_seaweedfs_reads_in_spark(spark: SparkSession, run_prefix: str) -> None:
    writer = _writer(run_prefix)
    s3, root = writer.filesystem, writer.root
    truth = generate(load_profile("tiny"), writer)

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


class _Killed(FileSystemWriter):
    def __init__(self, inner: FileSystemWriter, limit: int) -> None:
        super().__init__(inner.filesystem, inner.root)
        self.limit = limit

    def write(self, path: str, data: bytes) -> None:
        if self.limit == 0:
            raise OSError("killed")
        self.limit -= 1
        super().write(path, data)


class _Counting(FileSystemWriter):
    def __init__(self, inner: FileSystemWriter) -> None:
        super().__init__(inner.filesystem, inner.root)
        self.changes = 0

    def write(self, path: str, data: bytes) -> None:
        self.changes += 1
        super().write(path, data)

    def delete(self, path: str) -> None:
        self.changes += 1
        super().delete(path)


def test_interrupted_generation_on_seaweedfs_resumes_then_skips(run_prefix: str) -> None:
    """Lead D1: an interrupted landing is never complete; a rerun finishes it; a third run is
    a no-op that writes and deletes nothing."""
    writer, tiny = _writer(run_prefix), load_profile("tiny")
    with pytest.raises(OSError, match="killed"):
        generate_landing(tiny, _Killed(writer, limit=40))
    assert writer.read(MARKER) is not None and writer.read(MANIFEST) is None
    truth, generated = generate_landing(tiny, writer)
    assert generated and writer.read(MANIFEST) is not None
    again = _Counting(writer)
    assert generate_landing(tiny, again) == (truth, False)
    assert again.changes == 0
