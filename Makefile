SHELL := /bin/bash
PY := uv run python
DBT := DBT_PROFILES_DIR=dbt_project uv run dbt

# One place decides where the warehouse lives. Override with
#   make dbt WEATHER_DUCKDB_PATH=/tmp/other.duckdb
WEATHER_DUCKDB_PATH ?= $(CURDIR)/data/warehouse/weather.duckdb
export WEATHER_DUCKDB_PATH

.PHONY: help setup data dbt narratives narratives-full validate export test all clean

help:
	@echo "setup            create .venv with Python 3.12 and install dependencies"
	@echo "data             download 9 GHCN files and load the DuckDB raw schema"
	@echo "dbt              dbt build (models + tests) against data/warehouse/weather.duckdb"
	@echo "narratives       generate up to 10 Gemini narratives"
	@echo "narratives-full  generate every narrative in the configured window (20 calls)"
	@echo "validate         run the deterministic narrative validation and print a pass rate"
	@echo "export           write outputs/narratives_sample.{json,md}"
	@echo "test             pytest plus dbt build"
	@echo "all              data, dbt, narratives, validate"
	@echo "clean            remove build artefacts, downloaded data, and outputs"

setup:
	uv sync --python 3.12 --all-groups

data:
	$(PY) -m weather_platform.ingest

dbt:
	$(DBT) build --project-dir dbt_project --profiles-dir dbt_project

narratives:
	$(PY) -m weather_platform.narratives generate --limit 10

narratives-full:
	$(PY) -m weather_platform.narratives generate

validate:
	$(PY) -m weather_platform.narratives validate

export:
	$(PY) -m weather_platform.narratives export

test:
	uv run pytest
	$(DBT) build --project-dir dbt_project --profiles-dir dbt_project

all: data dbt narratives validate

clean:
	rm -rf dbt_project/target dbt_project/logs dbt_project/dbt_packages
	rm -rf data/raw data/warehouse .pytest_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -f outputs/narratives_sample.json outputs/narratives_sample.md
