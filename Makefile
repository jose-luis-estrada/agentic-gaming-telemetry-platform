.PHONY: install format format-check lint typecheck test check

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

test:
	uv run pytest

check: lint format-check typecheck test
