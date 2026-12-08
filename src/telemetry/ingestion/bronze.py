"""Landing -> bronze.<source>: every landed row, once, with lineage (plan Task 5, ADR-0004).

Idempotency is per file: a run reads only landing files whose path is not yet in Bronze's
`_source_file` and appends them in ONE Delta commit, so a file is either fully in Bronze or not
at all. Rows are identified by (`_source_file`, `_source_row`), the row's position in its file
(decision D3).
"""

from dataclasses import dataclass
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyarrow import fs
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from telemetry.contracts import SourceContract
from telemetry.environment import Environment, s3_filesystem

MANIFEST = "_manifest.json"
SPARK_TYPES: dict[str, T.DataType] = {
    "string": T.StringType(),
    "int": T.IntegerType(),
    "long": T.LongType(),
    "double": T.DoubleType(),
    "timestamp": T.TimestampType(),
}


class LandingIncomplete(RuntimeError):
    """The landing has no manifest, so it may still be being written."""


@dataclass(frozen=True)
class IngestResult:
    files_new: int
    rows_appended: int


def spark_schema(contract: SourceContract) -> T.StructType:
    """Contract columns plus the event_date partition; all nullable (Bronze keeps every row)."""
    fields = [T.StructField(c.name, SPARK_TYPES[c.type], True) for c in contract.columns]
    return T.StructType([*fields, T.StructField(contract.partition_column, T.DateType(), True)])


def require_manifest(filesystem: fs.FileSystem, root: str) -> None:
    if filesystem.get_file_info(f"{root}/{MANIFEST}").type != fs.FileType.File:
        raise LandingIncomplete(f"no {MANIFEST} in {root}: landing incomplete, refusing to ingest")


def landing_files(filesystem: fs.FileSystem, root: str, source: str) -> list[str]:
    """Sorted parquet file paths of one source under the landing root."""
    selector = fs.FileSelector(f"{root}/{source}", recursive=True, allow_not_found=True)
    return sorted(
        i.path
        for i in filesystem.get_file_info(selector)
        if i.type == fs.FileType.File and i.path.endswith(".parquet")
    )


def ingest(
    spark: SparkSession,
    contract: SourceContract,
    envt: Environment,
    run_id: str,
    *,
    database: str = "bronze",
) -> IngestResult:
    """Append the not-yet-ingested landing files of one source to `<database>.<source>`."""
    scheme, _, lake = envt.lake_uri.partition("://")
    landing = f"{lake}/landing"
    filesystem = s3_filesystem(envt)
    require_manifest(filesystem, landing)

    table = f"{database}.{contract.name}"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    ingested: set[str] = set()
    if spark.catalog.tableExists(table):
        ingested = {r[0] for r in spark.table(table).select("_source_file").distinct().collect()}
    new = [
        uri
        for uri in (f"{scheme}://{p}" for p in landing_files(filesystem, landing, contract.name))
        if uri not in ingested
    ]
    if not new:
        return IngestResult(files_new=0, rows_appended=0)

    rows = (
        spark.read.schema(spark_schema(contract))
        .option("basePath", f"{scheme}://{landing}/{contract.name}")
        .parquet(*new)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.row_index").alias("_source_row"),
            F.lit(datetime.now(UTC)).cast("timestamp").alias("_ingested_at"),
            F.lit(run_id).alias("_run_id"),
        )
    )
    rows.write.format("delta").mode("append").partitionBy(contract.partition_column).saveAsTable(
        table
    )
    # The latest commit is this append: stages are single-writer (spec section 6, ADR-0004).
    metrics = DeltaTable.forName(spark, table).history(1).first()
    appended = int(metrics["operationMetrics"]["numOutputRows"]) if metrics else 0
    return IngestResult(files_new=len(new), rows_appended=appended)
