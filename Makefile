PIPELINE_VERSION ?= dev
BASE_IMAGE := weather-base:$(PIPELINE_VERSION)
COMPOSE_FILE := docker/compose.yml
ENV_FILE := $(wildcard .env)
COMPOSE := docker compose -f $(COMPOSE_FILE) $(if $(ENV_FILE),--env-file $(ENV_FILE),)
APP_COMPOSE := $(COMPOSE)
TOOLS_COMPOSE := $(COMPOSE) --profile tools

.PHONY: up base build down clean ui trigger logs fetch test lint hello-python hello-dbt shell-python shell-dbt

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
	$(TOOLS_COMPOSE) run --rm dbt build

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

logs:
	$(APP_COMPOSE) logs -f airflow-scheduler airflow-dag-processor

hello-python:
	$(TOOLS_COMPOSE) run --rm python

fetch:
	$(TOOLS_COMPOSE) run --rm python python -m weather_platform.land

test:
	cd python && uv run pytest -q

lint:
	cd python && uv run ruff check . && uv run ruff format --check .

hello-dbt:
	$(TOOLS_COMPOSE) run --rm dbt build

shell-python:
	$(TOOLS_COMPOSE) run --rm python bash

shell-dbt:
	$(TOOLS_COMPOSE) run --rm --entrypoint bash dbt
