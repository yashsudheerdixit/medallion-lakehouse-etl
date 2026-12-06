PYTHON ?= python
BATCH_DATE ?= 2026-12-01

.PHONY: install generate run run-all dashboard test lint clean

install:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

generate:
	$(PYTHON) -m src.generate_data

run:
	$(PYTHON) -m src.pipeline.run_pipeline --batch-date $(BATCH_DATE)

run-all:
	$(PYTHON) -m src.pipeline.run_pipeline --all-batches

dashboard:
	$(PYTHON) -m src.export_dashboard_data

test:
	pytest

lint:
	ruff check src tests

clean:
	rm -rf data/raw data/bronze data/silver data/quarantine data/gold .pytest_cache .ruff_cache
