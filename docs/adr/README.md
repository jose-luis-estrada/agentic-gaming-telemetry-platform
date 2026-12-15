# Architecture Decision Records

Format and rules: [0001](0001-record-architecture-decisions.md). Start new records from [template.md](template.md).

| ADR | Title | Status |
|---|---|---|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions | Accepted |
| [0002](0002-stack-versions.md) | Stack versions | Accepted; dbt-core pin superseded by [0003](0003-pipeline-image.md) |
| [0003](0003-pipeline-image.md) | Pipeline image and locked dependencies | Accepted; driver memory superseded by [0008](0008-single-writer.md) |
| [0004](0004-bronze-idempotency.md) | Bronze ingest and quarantine idempotency | Accepted |
| [0005](0005-silver-dedup.md) | Silver deduplication and incremental merge | Accepted |
| [0006](0006-gold-incremental-partitions.md) | Gold horizon and incremental partitions | Accepted |
| [0007](0007-bronze-clock-guard.md) | Bronze ingestion clock guard | Accepted |
| [0008](0008-single-writer.md) | Single writer and stage ordering | Accepted |
| [0009](0009-pyspark-dbt-boundary.md) | PySpark and dbt boundary | Proposed (records spec section 5) |
