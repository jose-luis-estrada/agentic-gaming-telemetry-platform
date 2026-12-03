.PHONY: install format format-check lint typecheck test check up down shell bucket test-integration

# Compose credentials: a real .env always wins; otherwise the dummy .env.example (decision D1).
ENV_FILE ?= $(firstword $(wildcard .env) .env.example)
COMPOSE = docker compose --env-file $(ENV_FILE)
BUCKET = lake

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

# Idempotent: create the bucket only if SeaweedFS does not list it yet.
bucket:
	$(COMPOSE) exec -T seaweedfs sh -c \
	  'echo s3.bucket.list | weed shell | grep -qw $(BUCKET) || echo "s3.bucket.create -name $(BUCKET)" | weed shell'

test-integration:
	$(COMPOSE) exec -T pipeline pytest -m integration tests/integration
