# Docker cluster

A local Airflow 3.4 cluster that runs two purpose-built runner images.

- `weather-python` runs the pipeline's Python stages.
- `weather-dbt` runs the dbt project.
- Airflow uses the official `apache/airflow:3.4.0` image, which already bundles the Docker provider.

## Bring it up

```bash
make up
```

This builds the shared base image, builds the two runner images, starts Postgres and the four Airflow services, waits for the api-server health check, then runs the Python and dbt hello containers once.

Airflow UI: http://localhost:8080, user `airflow`, password `airflow`. Override with `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` in `.env`.

All container definitions live under `docker/`. Compose is `docker/compose.yml`, so direct invocations look like `docker compose -f docker/compose.yml --env-file .env up -d`. The Makefile wraps that.

## Common commands

| Command | Does |
|---|---|
| `make up` | Build and start everything, then run the hello containers |
| `make fetch` | Fetch the five station files and four reference files into the landing volume |
| `make ingest` | Load the newest land run into the DuckDB warehouse |
| `make test` | Run the Python test suite on the host |
| `make hello-python` | Run the Python hello container |
| `make hello-dbt` | Run `dbt build` in the dbt image |
| `make trigger` | Unpause and trigger `weather_pipeline` in Airflow |
| `make logs` | Follow scheduler and dag-processor logs |
| `make shell-python` / `make shell-dbt` | Interactive shells in the runner images |
| `make down` | Stop containers, keep volumes |
| `make clean` | Stop containers and delete volumes |

## Layout

| Path | Purpose |
|---|---|
| `docker/base/Dockerfile` | Shared base: Python 3.12, uv, non-root `app` at UID 10001, `/data` mounts |
| `docker/python/Dockerfile` | Python runner image; built from the `python/` context |
| `docker/dbt/Dockerfile` | dbt runner image; built from the `dbt/` context |
| `docker/compose.yml` | Postgres, Airflow services, volume init, runner build definitions |
| `python/` | Package manifest, lock file, and the `weather_platform` package |
| `dbt/` | Pinned requirements, dbt project, profiles, and hello model |
| `dags/weather_pipeline.py` | One DockerOperator per stage, image chosen per task |

The Dockerfiles live in `docker/`; their build contexts stay in `python/` and `dbt/` so each image only ships the code it needs. The `Dockerfile.dockerignore` files next to each Dockerfile scope those contexts.

## How the pieces connect

Airflow never imports pipeline code. The scheduler creates sibling runner containers through the Docker socket. Each task mounts the volume it needs and runs the command for its stage. State lives in the `weather-warehouse` DuckDB volume, not in XCom.

The two runner images share `weather-base`, which pins the Python version and UID. `dbt/requirements.txt` pins `duckdb` to the same version as `python/uv.lock`. Keep those in sync.

The data volumes carry explicit names (`weather-landing`, `weather-warehouse`, `weather-outputs`) so containers created outside Compose can mount them.

The `config-init` service copies `config/` into the `weather-config` named volume before the scheduler starts. Airflow-created runner containers mount that volume, so the DAG needs no host paths. After editing the config, run `make up` again to refresh the copy.

## Data fetch

`make fetch` runs `python -m weather_platform.land` in the Python image. It reads `config/pipeline.yml`, downloads the five station files and the four reference files from NCEI, and writes each one to the `weather-landing` volume.

The landing store is content addressed. Station files land under `observations/<station_id>/<sha256>.csv.gz`; reference files land under `reference/<sha256>/<file_name>`. Each run writes `manifests/<run_id>.json` with the URL, hash, byte count, and status for every file. Fetching the same bytes again reuses the existing file and records `reused` instead of writing a duplicate.

Land keeps the ETag and Last-Modified of each file in `state.json` on the landing volume and sends them with the next request. NCEI answers `304 Not Modified` when nothing changed, and land records `unchanged` without downloading anything; the five station files normally change daily, while the reference files change every few days. If a state entry points at a file that no longer exists, or `--force` is passed, land skips the validators and downloads again. The command prints one line per file and a summary, both counting only the bytes actually transferred.

A failed file is recorded in the manifest with its error, the remaining files are still attempted, and the task exits non-zero so the run stops before ingest. The state and manifest are written either way, so a retry only refetches the failed files. The station files are requested under the legacy `CAN` name that NCEI serves, while every warehouse id stays in the `CA0` form.

## Ingest

`make ingest` runs `python -m weather_platform.ingest` in the Python image. It reads the manifest of the newest land run, or the run named by `--run-id`, and loads each file into the DuckDB warehouse on the `weather-warehouse` volume.

Observations go to `raw.observations` with their flags, the file's sha256, and the load timestamp. Reference files go to `raw.stations`, `raw.inventory`, and `raw.countries`. Rows never overwrite each other: a new file version appends a new set of rows, and dbt staging keeps the latest version per station, so revisions stay visible in raw. `readme.txt` is landed for provenance and ignored here.

The raw tables are derived from the parser dataclasses in `python/weather_platform/ghcnd.py`, and the operational tables — `raw.station_watermark`, `raw.ingest_ledger`, `quality.issues` — are declared in `python/weather_platform/schema.py`. The DDL, insert, and upsert statements are generated from either definition, so the loader carries no hand-written SQL.

Each file is streamed line by line and inserted in batches of 10,000 rows inside its own transaction. Memory stays bounded however large the file is, and a failure still rolls back the whole file.

Each file loads in one transaction that also updates `raw.station_watermark` and writes a row to `raw.ingest_ledger`, keyed by `(logical_name, sha256, parser_version)`. That makes retries safe: files already committed are skipped without touching the landing copy, a failed file rolls back with no partial rows, and the remaining files still load. The command exits non-zero if any file failed, so the DAG stops before dbt. Anomalies are written to `quality.issues` with the file version and line number.

## Reset

```bash
make clean
make up
```

`make clean` deletes Postgres metadata and the warehouse. It does not touch the repository.

## Notes

- The Gemini key stays out of Airflow. Set `WEATHER_ENV_PATH` in `.env` to the absolute path of the repo's `.env`; the narrate task mounts that file read-only.
- The runner images run as UID 10001. `volumes-init` fixes ownership on the named volumes before first use. On a fresh volume this is a no-op; it exists for volumes created by an earlier run.
- The scheduler runs as root because the Docker socket on Docker Desktop for macOS is root-owned and not group-writable. The runner containers it creates still run as UID 10001 from their images. The other Airflow services run as UID 50000.
- The Docker provider ships inside `apache/airflow:3.4.0`, so `_PIP_ADDITIONAL_REQUIREMENTS` stays empty. Do not set it for the root scheduler; the image entrypoint refuses to pip-install as root and exits.
- If `docker pull` fails with an EOF while builds still succeed, Docker Desktop is using a broken system proxy. Set Settings > Resources > Proxies to Off, or to a working manual proxy. BuildKit pulls work even when the daemon's pull path does not.
- If port 8080 is taken, change the published port in `docker/compose.yml`.
- Behind a proxy, add `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY` to the Airflow and runner environments. The runner images need outbound access for NCEI and Gemini.
