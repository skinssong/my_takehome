from __future__ import annotations

import os
from datetime import datetime, timedelta

import yaml
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, get_current_context, task
from docker.types import Mount

VERSION = os.environ.get("PIPELINE_VERSION", "dev")
PYTHON_IMAGE = f"weather-python:{VERSION}"
DBT_IMAGE = f"weather-dbt:{VERSION}"
ENV_PATH = os.environ.get("WEATHER_ENV_PATH", "")

CONFIG_PATH = "/app/config/pipeline.yml"
with open(CONFIG_PATH, encoding="utf-8") as config_file:
    PIPELINE_CONFIG = yaml.safe_load(config_file)

# NCEI publishes daily. Calibrate this time against the Last-Modified headers
# land records in state.json before treating it as final.
SCHEDULE = "0 14 * * *"
WINDOW_START = "2025-01-01"  # Keep in sync with config/pipeline.yml and dbt_project.yml.
NARRATE_LIMIT = int(PIPELINE_CONFIG["narrative"]["max_rows"])
FULL_REFRESH_WEEKDAY = 6  # Sunday, Monday=0.
RUN_ID = "{{ run_id }}"

LANDING = Mount(target="/data/landing", source="weather-landing", type="volume")
WAREHOUSE = Mount(target="/data/warehouse", source="weather-warehouse", type="volume")
OUTPUTS = Mount(target="/data/outputs", source="weather-outputs", type="volume")
CONFIG = Mount(target="/app/config", source="weather-config", type="volume", read_only=True)

DBT_VARS = (
    '--vars \'{"window_start": "{{ params.window_start }}", '
    '"window_end": "{{ (dag_run.conf or {}).get(\'window_end\') or '
    '(dag_run.logical_date or dag_run.start_date).strftime(\'%Y-%m-%d\') }}"}\''
)


def runner(
    task_id: str,
    image: str,
    command: str,
    mounts: list[Mount],
    environment: dict[str, str] | None = None,
    *,
    retries: int = 1,
    timeout_minutes: int = 15,
    trigger_rule: str = "all_success",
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
        retries=retries,
        execution_timeout=timedelta(minutes=timeout_minutes),
        trigger_rule=trigger_rule,
    )


def dbt_command(*, full_refresh: bool = False) -> str:
    flag = "--full-refresh " if full_refresh else ""
    return f"build {flag}{DBT_VARS}"


@task.branch
def choose_model_run() -> str:
    context = get_current_context()
    dag_run = context["dag_run"]
    conf = dag_run.conf or {}
    if conf.get("force_full_refresh"):
        return "model_full"
    run_date = dag_run.logical_date or dag_run.start_date
    if run_date.weekday() == FULL_REFRESH_WEEKDAY:
        return "model_full"
    return "model_daily"


with DAG(
    dag_id="weather_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=SCHEDULE,
    catchup=False,
    max_active_tasks=1,
    max_active_runs=1,
    params={"window_start": WINDOW_START, "narrate_limit": NARRATE_LIMIT},
    tags=["weather"],
) as dag:
    land = runner(
        "land",
        PYTHON_IMAGE,
        f"python -m weather_platform land --config {CONFIG_PATH} --run-id {RUN_ID}",
        [LANDING, WAREHOUSE, OUTPUTS, CONFIG],
    )
    ingest = runner(
        "ingest",
        PYTHON_IMAGE,
        f"python -m weather_platform ingest --config {CONFIG_PATH} --run-id {RUN_ID}",
        [LANDING, WAREHOUSE, OUTPUTS, CONFIG],
        retries=1,
        timeout_minutes=30,
    )
    model_daily = runner(
        "model_daily",
        DBT_IMAGE,
        dbt_command(),
        [WAREHOUSE],
        retries=1,
        timeout_minutes=15,
    )
    model_full = runner(
        "model_full",
        DBT_IMAGE,
        dbt_command(full_refresh=True),
        [WAREHOUSE],
        retries=0,
        timeout_minutes=60,
    )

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
        f"python -m weather_platform narrate --config {CONFIG_PATH}"
        " --limit {{ (dag_run.conf or {}).get('narrate_limit') or params.narrate_limit }}",
        narrate_mounts,
        narrate_env,
        retries=0,
        timeout_minutes=30,
        trigger_rule="none_failed_min_one_success",
    )
    # The .env bind source is data, not a template file; everything else is inline Jinja.
    narrate.template_ext = ()
    refresh = runner(
        "refresh",
        DBT_IMAGE,
        "build --select rpt_narrative_status",
        [WAREHOUSE],
        retries=0,
        timeout_minutes=15,
        trigger_rule="all_done",
    )

    branch = choose_model_run()
    land >> ingest >> branch
    branch >> [model_daily, model_full]
    [model_daily, model_full] >> narrate
    narrate >> refresh
