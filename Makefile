# Convenience wrappers only: every target is a thin alias for a documented
# `uv run ...` / `docker compose ...` command (see CLAUDE.md "Commands").
.DEFAULT_GOAL := help
.PHONY: help setup lint test test-integration up down demo clean

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

setup: ## Install dependencies and the git pre-commit hook
	uv sync
	uv run pre-commit install

lint: ## Run all pre-commit hooks (ruff, ruff-format, mypy, gitleaks, ...) on every file
	uv run pre-commit run --all-files

test: ## Unit tests (integration excluded by default)
	uv run pytest

test-integration: ## Integration tests against Azurite (start it first, see CLAUDE.md)
	uv run pytest -m integration

up: ## Start Azurite and local Airflow (UI: http://localhost:8080)
	uv run python scripts/local_airflow.py up

down: ## Stop local services (the lake is kept)
	uv run python scripts/local_airflow.py down

demo: ## Up, backfill 72 h, run the DAG once and show the result (needs both source keys)
	uv run python scripts/local_airflow.py demo

clean: ## Stop local services and delete the lake (the demo's volumes)
	uv run python scripts/local_airflow.py clean
