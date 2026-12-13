.PHONY: install test test-all lint format demo serve run ui check clean

install:
	uv venv --python 3.12 -q
	VIRTUAL_ENV=.venv uv pip install -q -e ".[dev]"

# Fast loop: skips the tests that run many dbt builds.
test:
	.venv/bin/pytest -q -m "not slow"

# Everything, as CI runs it.
test-all:
	.venv/bin/pytest -q

lint:
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .

format:
	.venv/bin/ruff format .
	.venv/bin/ruff check --fix .

# Offline end-to-end run: one pipeline run per simulated day, then reconcile with the source.
demo:
	.venv/bin/shopelt demo --days 14

# The simulated shop API on :8750 (terminal 1), then the pipeline against it (terminal 2).
serve:
	.venv/bin/shopelt serve

run:
	.venv/bin/shopelt run

# Dagster UI at http://localhost:3000 (needs `make serve` running).
ui:
	DAGSTER_HOME=$(PWD)/.dagster .venv/bin/dagster dev -m shopelt.orchestration

check: lint test

clean:
	rm -rf data dbt/target dbt/logs .dagster
