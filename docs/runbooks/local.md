# Local runbook (M1)

How to start, stop, reset and troubleshoot the local stack. Commands run from the repository root
on the host; `make` wraps `docker compose` with the right env file (a real `.env` if present,
otherwise the dummy `.env.example`). Use the make targets rather than plain `docker compose`: plain
Compose reads only `.env` and lets shell `AWS_*` variables override it.

## Start

```bash
make up                         # build the image if needed, start both services, create the bucket
make pipeline PROFILE=tiny      # or PROFILE=dev; add PREFIX=name to isolate a run
```

`make up` waits for the SeaweedFS health check and is safe to repeat (the bucket step is
idempotent). `make pipeline` takes the single-writer lock (`/metastore/pipeline.lock`, ADR-0008)
and runs generate → ingest → gate → `dbt build` → `dbt docs generate` → reconcile; the first stage
that fails stops the run with a non-zero exit code. Logs are JSON lines on stdout.

Stages by hand (`make shell`, then `python -m telemetry.cli generate|ingest|gate|reconcile ...` or
`dbt build --project-dir dbt --profiles-dir dbt/profiles`) do **not** take the lock: run them only
when no pipeline run is active.

## Stop

```bash
make down
```

Removes the containers only. The lake (volume `telemetry_seaweed`) and the metastore (volume
`telemetry_metastore`) are kept, so the next `make up` sees the same tables.

## Rerun and recover

Every stage is safe to rerun: generate skips a landing that already holds the same profile,
ingest skips files already in Bronze (ADR-0004), the gate's quarantine is a MERGE, Silver is an
incremental merge on the business key (ADR-0005) and Gold rewrites whole `event_date` partitions
(ADR-0006). After a failed or killed run, **rerun the same command with the same `PROFILE` and
`PREFIX`**: that is the recovery procedure, tested for a kill during the first Bronze write, during
`dbt build` and between stages (`docs/agentic-log/m1-checkpoints.md`).

Two Gold cases are not repaired by a normal rerun (ADR-0006): a partition that became empty, and an
event whose `event_date` moved. `assert_horizon_split` detected both on a handcrafted set, but
detection is not guaranteed for every input or at dev scale (ADR-0006). Repair Gold with a full
refresh of the Gold models only, with no pipeline run active:

```bash
make shell
dbt build --project-dir dbt --profiles-dir dbt/profiles --full-refresh \
  --select player_daily late_after_close revenue_daily game_health_daily
# for a prefixed run add: --vars '{"db_prefix": "name_"}'
```

## Reset (destructive)

Resetting deletes **all** local data of the `telemetry` project: every profile and every prefix,
the lake and the metastore. Prefer a new `PREFIX` when you only need a clean run.

```bash
make down
docker volume rm telemetry_seaweed telemetry_metastore   # deletes all lake and metastore data
make up
```

Delete only the two volumes named here; other projects on the same Docker host have their own.
Never delete the lake without the metastore or the other way round: the metastore would point at
missing files, or files would exist without tables.

## Isolated stacks and prefixes

- `PREFIX=name` keeps a run apart inside the same stack: files under `s3a://lake/_it/name/` and
  tables `name_bronze`, `name_quarantine`, `name_silver`, `name_gold`. Reconcile with
  `make reconcile PREFIX=name`.
- `COMPOSE_PROJECT_NAME=other make up` starts a separate stack with its own volumes
  (`other_seaweed`, `other_metastore`); pass the same variable to every later command. Stop the
  other stack first: two stacks do not fit in about 8 GB of memory. The image tag
  `telemetry-pipeline:dev` is shared by all stacks.

## Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| A stage exits 137, or `docker inspect telemetry-pipeline-1 --format '{{.State.OOMKilled}}'` (or `telemetry-seaweedfs-1`) is `true` | A container hit its memory limit (pipeline 6 GiB, SeaweedFS 1 GiB). Most likely in a fresh dev `dbt build`. | `make up` (idempotent; it restarts a stopped container, for example an OOM-killed SeaweedFS), then rerun the same `make pipeline` command. Recovery is expected from stage idempotency but untested after an OOM kill. Give Docker Desktop about 8 GB and stop other stacks. Do not raise limits without updating ADR-0008. |
| Error `another pipeline run holds /metastore/pipeline.lock; wait for it to finish` (exit 1) | Another pipeline run (or one of its stages) holds the lock. | Wait for it; `docker top telemetry-pipeline-1` shows what runs. The lock is released when the last process holding it exits. |
| Error `landing holds profile '...' seed ..., not ...: reset the lake or use another --prefix` | The landing (un-prefixed or the given prefix) already holds a different profile or seed. Nothing was changed. | Use a new `PREFIX`, or reset. |
| Error `_manifest.json is unreadable (...); refusing to touch it` | The manifest does not match the current ground-truth schema, for example a lake generated before PR #13 (2026-12-08), which has no `late_after_close`. | Use a new `PREFIX`, or reset. |
| Error `landing holds an interrupted generation of ...` or `landing has files but no manifest ...` | A generate run was killed, or the landing holds foreign files. | Inspect the landing; for an interrupted run of the same profile, rerun the same command. |
| Error `_manifest.json ... is unreadable ...: it was written by an older generator` or `no _manifest.json ...` (reconcile) | No usable `_manifest.json` for that landing (generate never finished, or an old manifest). | Run `make pipeline` for that profile and prefix first. |
| `StorageUnavailable` at start | SeaweedFS not up, wrong endpoint, or the bucket is missing. | `make up` (it waits for health and creates the bucket); `make bucket` on its own. |
| A stage hangs for minutes with no output, then fails with a Java stack trace about `s3a`, `UnknownHost` or retries | A Spark-side s3a setting is wrong (finding F1): the start-up check uses pyarrow, not Spark's config, so it passes. | Check `docker/spark-defaults.conf`, especially `fs.s3a.path.style.access true` and the endpoint. A thread dump: list the Spark JVM inside the container with `docker exec telemetry-pipeline-1 sh -c 'ps -eo pid,args \| grep "[S]parkSubmit"'` (PIDs from `docker top` are host PIDs and do not match), then `docker exec telemetry-pipeline-1 kill -QUIT <pid>` with that PID; the dump appears in the terminal running `make pipeline`. |
| SeaweedFS log line `Failed to load IAM configuration: no signing key found for STS service` | Known start-up message (ADR-0002). | None needed; static keys work. |
| `dbt test` fails `assert_horizon_split` | Stale Gold partition (see Rerun and recover). | Full refresh of the Gold models. |
| Integration or e2e tests fail with metastore lock errors | Two test runs (or a test and a pipeline) share the one Derby metastore. | Run `make test-integration` and `make test-e2e` one at a time, with no pipeline running. |
