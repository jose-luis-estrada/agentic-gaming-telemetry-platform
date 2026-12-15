# 0009. PySpark and dbt boundary

- Status: Accepted (Lead, 2026-12-15). Records the boundary the Lead approved in spec section 5 on
  2026-11-28; written in M1 Task 10 so the decision has its own record. No new commitments.
- Date: 2026-12-15

## Context
Spec section 9 lists a "PySpark/dbt boundary" ADR among the M1 deliverables. The boundary itself
was decided in the approved spec (section 5) and has governed every M1 task, but it was only
recorded there and spread across ADR-0004 (Bronze), ADR-0005 (Silver) and ADR-0006 (Gold). Two
engines touch the same Delta tables through one Hive metastore, so who writes which layer must be
unambiguous.

## Decision
- **PySpark owns landing → Bronze and the quality gate**: `telemetry.ingestion.bronze.ingest`
  (contract-driven read, lineage columns, file-level idempotency) and
  `telemetry.quality.gate.apply_gate` (row rules from `config/sources/*.yaml`, quarantine MERGE).
  This work is programmatic and config-driven: a new source is one YAML file, no framework code.
- **dbt owns Silver and Gold**: `dbt/models/silver/` (bounded dedup, incremental `merge`) and
  `dbt/models/gold/` (48h horizon, `insert_overwrite` by `event_date`), with their tests, lineage
  and docs. This is set-based SQL that is meant to move to dbt-databricks in M5.
- dbt reads Bronze and quarantine only as `sources` (`dbt/models/sources.yml`); PySpark never
  writes Silver or Gold, and dbt never writes Bronze or quarantine.
- Both run in the same image with the same `docker/spark-defaults.conf` (ADR-0003), strictly one
  after the other under the single-writer lock (ADR-0008); dbt runs only after both gates.
- Reconcile (PySpark, read-only) checks every layer against the generator's ground truth.

## Alternatives
- **Everything in dbt** (Python models or SQL over landing files): loses the per-file
  idempotency and lineage (`_source_file`, `_source_row`) that ADR-0004 builds in PySpark, and
  makes the YAML contract a SQL generator problem.
- **Everything in PySpark**: loses dbt's tests, lineage, docs and the portability of the Silver
  and Gold SQL to dbt-databricks.

## Consequences
- Easier: each layer has one owner; Silver and Gold are plain SQL with dbt tests; adding a source
  needs a contract YAML, a dbt source entry and its Silver models (Gold only where it is used),
  but no new ingestion or gate code.
- Harder: two engines share one metastore and one lake, so ordering matters (a row quarantined
  after it reached Silver is never removed, ADR-0005); this is why ADR-0008 enforces the order.
- dbt-spark's session mode runs Spark inside the dbt process (ADR-0002): a dev and CI
  convenience, not a production execution model.

## Verification
- Stage order and "dbt only after both gates": `tests/unit/test_pipeline.py`
  (`test_dbt_runs_only_after_both_gates`), ADR-0008.
- Ownership in code: ingestion and gate write only `<prefix>bronze.*` and `<prefix>quarantine.*`
  (`src/telemetry/ingestion/bronze.py`, `src/telemetry/quality/gate.py`); dbt sources read those
  schemas and models write `<prefix>silver` and `<prefix>gold` (`dbt/models/sources.yml`,
  `dbt/macros/generate_schema_name.sql`).
- End to end: `tests/e2e/test_pipeline_tiny.py` and the CI `dbt` job run the whole order and pass
  reconcile 14/14.
