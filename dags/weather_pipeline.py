from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

VERSION = os.environ.get("PIPELINE_VERSION", "dev")
PYTHON_IMAGE = f"weather-python:{VERSION}"
DBT_IMAGE = f"weather-dbt:{VERSION}"
ENV_PATH = os.environ.get("WEATHER_ENV_PATH", "")

LANDING = Mount(target="/data/landing", source="weather-landing", type="volume")
WAREHOUSE = Mount(target="/data/warehouse", source="weather-warehouse", type="volume")
OUTPUTS = Mount(target="/data/outputs", source="weather-outputs", type="volume")
CONFIG = Mount(target="/app/config", source="weather-config", type="volume", read_only=True)


def runner(
    task_id: str,
    image: str,
    command: str,
    mounts: list[Mount],
    environment: dict[str, str] | None = None,
) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image=image,
        command=command,
        mounts=mounts,
        environment=environment or {},
        auto_remove="force",
        force_pull=False,
        mount_tmp_dir=False,
        retries=1,
    )


with DAG(
    dag_id="weather_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_tasks=1,
    max_active_runs=1,
    tags=["weather"],
) as dag:
    land = runner(
        "land",
        PYTHON_IMAGE,
        "python -m weather_platform.land --config /app/config/pipeline.yml --run-id {{ run_id }}",
        [LANDING, WAREHOUSE, OUTPUTS, CONFIG],
    )
    ingest = runner(
        "ingest",
        PYTHON_IMAGE,
        "python -m weather_platform.ingest --config /app/config/pipeline.yml"
        " --run-id {{ run_id }}",
        [LANDING, WAREHOUSE, OUTPUTS, CONFIG],
    )
    model = runner("model", DBT_IMAGE, "build", [WAREHOUSE])

    narrate_mounts = [LANDING, WAREHOUSE, OUTPUTS, CONFIG]
    narrate_env = {}
    if ENV_PATH:
        narrate_mounts.append(
            Mount(target="/run/weather/.env", source=ENV_PATH, type="bind", read_only=True)
        )
        narrate_env["WEATHER_ENV_FILE"] = "/run/weather/.env"
    narrate = runner(
        "narrate",
        PYTHON_IMAGE,
        "python -m weather_platform narrate",
        narrate_mounts,
        narrate_env,
    )

    land >> ingest >> model >> narrate
