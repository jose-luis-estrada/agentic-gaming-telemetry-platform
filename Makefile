.PHONY: install format format-check lint typecheck test check up down shell bucket test-integration \
	pipeline reconcile test-e2e

# Compose credentials: a real .env always wins; otherwise the dummy .env.example (decision D1).
# Compose prefers shell variables over --env-file, so the credential variables are removed from
# the environment first: only the env file can supply them. `make up ENV_FILE=...` still works.
ENV_FILE := $(firstword $(wildcard .env) .env.example)
COMPOSE = env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY docker compose --env-file $(ENV_FILE)
BUCKET = lake
# make pipeline PROFILE=dev; PREFIX=name isolates a run under s3a://lake/_it/name and name_* tables.
PROFILE ?= tiny
PREFIX ?=
CLI = $(COMPOSE) exec -T pipeline python -m telemetry.cli $(if $(PREFIX),--prefix $(PREFIX))

install:
	uv sync
	uv run pre-commit install

format:
	uv run ruff format .

format-check:
	uv run ruff format --check .

lint:
	uv run ruff check .

typecheck:
	uv run mypy

# Unit tests only: integration and e2e tests need the Compose stack (make test-integration).
test:
	uv run pytest -m "not integration and not e2e"

check: lint format-check typecheck test

up:
	$(COMPOSE) up -d --build --wait
	$(MAKE) bucket

down:
	$(COMPOSE) down

shell:
	$(COMPOSE) exec pipeline bash

# Idempotent: create the bucket only if SeaweedFS does not list it (exact name), then fail
# loudly if it is still missing.
bucket:
	$(COMPOSE) exec -T seaweedfs sh -c \
	  'has() { echo s3.bucket.list | weed shell | grep -qE "^[[:space:]]*$(BUCKET)[[:space:]]"; }; \
	   has || echo "s3.bucket.create -name $(BUCKET)" | weed shell; \
	   has || { echo "bucket $(BUCKET) missing after create" >&2; exit 1; }'

test-integration:
	$(COMPOSE) exec -T pipeline pytest -m integration tests/integration

# Integration and e2e tests share the one embedded Derby metastore: run them one at a time.
test-e2e:
	$(COMPOSE) exec -T pipeline pytest -m e2e tests/e2e

# generate -> ingest -> gate -> dbt build -> dbt docs generate -> reconcile, strictly in sequence
# under one single-writer lock (ADR-0008); the first failing stage stops the run.
pipeline:
	$(CLI) pipeline --profile $(PROFILE)

# Only the last stage: check every layer against the landing's _manifest.json.
reconcile:
	$(CLI) reconcile
