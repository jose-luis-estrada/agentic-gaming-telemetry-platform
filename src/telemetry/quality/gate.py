"""bronze.<source> -> quarantine.<source>: rows failing a row rule (spec 5a, decision D3).

Rejects are MERGEd on (`_source_file`, `_source_row`) and only inserted when absent, so the
gate is idempotent and a rerun after any interruption completes it (ADR-0004). Business keys
are never used: two copies of one event_id are judged separately.
"""

from dataclasses import dataclass
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from telemetry.contracts import SourceContract
from telemetry.quality.rules import failed_rules

KEY = "q._source_file = r._source_file AND q._source_row = r._source_row"


@dataclass(frozen=True)
class GateResult:
    checked: int  # Bronze rows evaluated
    rejected: int  # rows newly quarantined by this run


def apply_gate(
    spark: SparkSession,
    contract: SourceContract,
    run_id: str,
    *,
    bronze_database: str = "bronze",
    quarantine_database: str = "quarantine",
) -> GateResult:
    bronze = spark.table(f"{bronze_database}.{contract.name}")
    checked = bronze.count()
    rejects = (
        bronze.withColumn("_reject_rule", failed_rules(contract))
        .filter(F.col("_reject_rule") != "")
        .drop("_run_id")  # the ingest run; quarantine records the gate run instead
        .withColumn("_rejected_at", F.lit(datetime.now(UTC)).cast("timestamp"))
        .withColumn("_run_id", F.lit(run_id))
    )
    table = f"{quarantine_database}.{contract.name}"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {quarantine_database}")
    if not spark.catalog.tableExists(table):
        rejects.limit(0).write.format("delta").partitionBy(contract.partition_column).saveAsTable(
            table
        )
    before = spark.table(table).count()
    (
        DeltaTable.forName(spark, table)
        .alias("q")
        .merge(rejects.alias("r"), KEY)
        .whenNotMatchedInsertAll()
        .execute()
    )
    # Counted, not read from history: a MERGE that inserts nothing may not commit at all.
    return GateResult(checked=checked, rejected=spark.table(table).count() - before)
