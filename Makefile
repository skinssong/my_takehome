PIPELINE_VERSION ?= dev
BASE_IMAGE := weather-base:$(PIPELINE_VERSION)
DBT_IMAGE := weather-dbt:$(PIPELINE_VERSION)
PYTHON_IMAGE := weather-python:$(PIPELINE_VERSION)
DUCKDB_UI_PORT ?= 4213
COMPOSE_FILE := docker/compose.yml
ENV_FILE := $(wildcard .env)
WEATHER_ENV_PATH ?= $(if $(wildcard .env),$(CURDIR)/.env,)
WINDOW_START ?= 2025-01-01
WINDOW_END ?= $(shell date -u +%Y-%m-%d)
DBT_VARS := --vars '{"window_start": "$(WINDOW_START)", "window_end": "$(WINDOW_END)"}'
LIMIT ?= 500
COMPOSE := WEATHER_ENV_PATH="$(WEATHER_ENV_PATH)" docker compose -f $(COMPOSE_FILE) $(if $(ENV_FILE),--env-file $(ENV_FILE),)
APP_COMPOSE := $(COMPOSE)
TOOLS_COMPOSE := $(COMPOSE) --profile tools

.PHONY: up base build down clean ui trigger trigger-full logs fetch ingest narrate narrate-dry narrate-supersede narrate-backfill test lint hello-python hello-dbt bootstrap transform transform-dev full-refresh docs docs-serve duckdb-ui shell-python shell-dbt

up: base
	$(TOOLS_COMPOSE) build
	$(APP_COMPOSE) up -d
	@echo "waiting for the Airflow api-server to become healthy..."
	@i=0; until [ "$$(docker inspect -f '{{.State.Health.Status}}' $$($(APP_COMPOSE) ps -q airflow-apiserver) 2>/dev/null)" = "healthy" ]; do \
		i=$$((i+1)); \
		if [ $$i -ge 60 ]; then \
			echo "Airflow did not become healthy in time"; $(APP_COMPOSE) ps; exit 1; \
		fi; \
		sleep 2; \
	done
	@echo "Airflow UI: http://localhost:8080 ($${AIRFLOW_ADMIN_USER:-airflow} / $${AIRFLOW_ADMIN_PASSWORD:-airflow})"
	$(TOOLS_COMPOSE) run --rm python
	$(TOOLS_COMPOSE) run --rm dbt --version

base:
	docker build --build-arg VERSION=$(PIPELINE_VERSION) -t $(BASE_IMAGE) ./docker/base

build: base
	$(TOOLS_COMPOSE) build

down:
	$(APP_COMPOSE) down

clean:
	$(APP_COMPOSE) down -v

ui:
	@open http://localhost:8080

trigger:
	$(APP_COMPOSE) exec airflow-apiserver airflow dags unpause weather_pipeline
	$(APP_COMPOSE) exec airflow-apiserver airflow dags trigger weather_pipeline

trigger-full:
	$(APP_COMPOSE) exec airflow-apiserver airflow dags unpause weather_pipeline
	$(APP_COMPOSE) exec airflow-apiserver airflow dags trigger weather_pipeline --conf '{"force_full_refresh": true}'

logs:
	$(APP_COMPOSE) logs -f airflow-scheduler airflow-dag-processor

hello-python:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform --help

hello-dbt:
	$(TOOLS_COMPOSE) run --rm dbt --version

fetch:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform land

ingest:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform ingest

narrate:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform narrate

narrate-dry:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform narrate --dry-run --limit 5

narrate-supersede:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform narrate --supersede

narrate-backfill:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform narrate --limit $(LIMIT)

# Order matters: dbt needs the raw tables created by fetch and ingest.
bootstrap: fetch ingest transform

test:
	cd python && uv run pytest -q

lint:
	cd python && uv run ruff check . && uv run ruff format --check .

transform:
	$(TOOLS_COMPOSE) run --rm dbt build $(DBT_VARS)

transform-dev:
	docker run --rm -v "$(CURDIR)/dbt:/app" -v weather-warehouse:/data/warehouse $(DBT_IMAGE) build $(DBT_VARS)

full-refresh:
	$(TOOLS_COMPOSE) run --rm dbt build --full-refresh $(DBT_VARS)

docs:
	docker run --rm -v "$(CURDIR)/dbt:/app" -v weather-warehouse:/data/warehouse $(DBT_IMAGE) docs generate

docs-serve:
	docker run --rm -p 8081:8081 -v "$(CURDIR)/dbt:/app" -v weather-warehouse:/data/warehouse $(DBT_IMAGE) docs serve --port 8081 --host 0.0.0.0

duckdb-ui:
	docker run --rm -p 127.0.0.1:$(DUCKDB_UI_PORT):$(DUCKDB_UI_PORT) \
		-e DUCKDB_UI_PORT=$(DUCKDB_UI_PORT) \
		-v "$(CURDIR)/docker/duckdb-ui:/opt/duckdb-ui" \
		-v weather-warehouse:/data/warehouse \
		--entrypoint python $(PYTHON_IMAGE) /opt/duckdb-ui/serve.py

shell-python:
	$(TOOLS_COMPOSE) run --rm python bash

shell-dbt:
	$(TOOLS_COMPOSE) run --rm --entrypoint bash dbt
