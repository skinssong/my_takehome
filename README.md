# Canadian Airport Weather Platform

A local data platform for five Canadian airport weather stations. Airflow runs the pipeline as containerized stages. Land fetches NOAA GHCN-Daily files. Ingest parses them into DuckDB. dbt builds the warehouse layers. Narrate calls Gemini for daily summaries and validates the result. The station list, reporting window, and narrative settings live in `config/pipeline.yml`.

| Metro | Station | GHCN id |
|---|---|---|
| Toronto | Toronto Pearson Intl A | CA006158731 |
| Montreal | Montreal Intl A (Trudeau) | CA007025251 |
| Vancouver | Vancouver Intl A (YVR) | CA001108395 |
| Calgary | Calgary Intl A (YYC) | CA003031092 |
| Ottawa | Ottawa Macdonald-Cartier Intl | CA006106001 |

Reporting window: 2025-01-01 to 2026-12-06.

## How this was built

I used an AI coding assistant to write all of the code. My work was to guide the research, choose the tools, make the design decisions, and review and run the result. The assistant also wrote the tests and the documentation drafts.

## Quickstart

You need Docker Desktop with Compose, `make`, and a Gemini API key. Host Python and uv are only needed for `make test` and `make lint`.

1. Copy the environment template.

   ```bash
   cp .env.example .env
   ```

2. Open `.env` and set `GEMINI_API_KEY`.

3. Build and start the cluster.

   ```bash
   make up
   ```

   This builds the base image and the two runner images, starts Postgres and the Airflow services, and waits for the api-server to become healthy.

4. Trigger the first full run.

   ```bash
   make trigger-full
   ```

5. Open the Airflow UI at http://localhost:8080. The default username and password are both `airflow`.

6. Watch the `weather_pipeline` run. The first run bootstraps the warehouse. Land writes the source files, and ingest creates the raw tables. `model_full` builds the dbt graph. Narrate generates a batch of station-days, and refresh rebuilds the narrative status report.

`make trigger-full` is the full-run path. `make bootstrap` is a local debugging shortcut that runs fetch, ingest, and an incremental `dbt build` outside Airflow. It skips narrate and the full refresh, so it is not a second backfill mechanism.

## Verify it worked

Run the Python tests:

```bash
make test
```

This runs 17 tests on the host.

Build the dbt project against the current warehouse:

```bash
make transform
```

This builds 27 models and runs 108 dbt tests. All tests must pass.

Inspect the result:

```bash
make duckdb-ui
```

By default, the UI listens on port 4213. Run this query to check the fact size:

```sql
select count(*) from main_marts.fct_daily_weather;
```

The run used here produced 23,541 fact rows across 3,523 station-days. `make narrate-backfill LIMIT=500` works through the narrative queue in bulk.

## Architecture

![Runtime topology: Airflow dispatches containers that share the landing and warehouse volumes and call NCEI and Gemini](docs/runtime-topology.svg)

Airflow schedules the DAG and creates a separate container for each task through the Docker socket. The Python image runs land, ingest, and narrate. The dbt image runs the model and refresh tasks. Named volumes store the landing files, the DuckDB warehouse, the narrative outputs, and the configuration. Postgres stores Airflow metadata.

The DAG runs land, then ingest, then one of the two model tasks, then narrate, then refresh.

Land downloads the five station files and four reference files. Ingest reads the run's manifest and appends typed rows to the raw tables. dbt builds staging views, intermediate views, and mart tables. Narrate reads the pending request view, calls Gemini, validates each narrative, and writes the outcomes. Refresh rebuilds `rpt_narrative_status`.

`weather_pipeline` runs daily at 14:00 UTC. Monday to Saturday, `model_daily` runs `dbt build` with a rolling `window_end`. On Sunday, or when a run sets `force_full_refresh`, `model_full` runs `dbt build --full-refresh`. The branch keeps the fact incremental on regular runs and rebuilds it once a week.

## Ingestion and idempotency

![Ingestion and idempotency: conditional fetch, ledger check, one transaction, raw versions, current selection, incremental fact](docs/ingestion-stages.svg)

Land has one job. It fetches bytes. Station files go under `observations/<station>/<sha256>.csv.gz`, and reference files go under `reference/<sha256>/<name>`. Land records the ETag and Last-Modified value in `state.json`. The next run sends those validators. A `304` writes an `unchanged` manifest entry that points at the existing file. New bytes get a new hash and a new path.

Ingest checks `raw.ingest_ledger` for `(logical_name, sha256, parser_version)` before it parses. A hit returns `skipped`. A miss opens one transaction per file, appends the rows, updates the watermark, and writes the ledger row. A failed file rolls back, so no partial rows land.

Ingest streams each file line by line and inserts rows in batches of 10,000 inside the file's transaction. Memory stays bounded even when a station file contains decades of history.

Raw keeps every version. `int_source_versions` ranks versions by `ingested_at` and `parser_version` and marks the newest as current. `int_observations_current` joins only the current hash. A retry cannot duplicate a load, and a revision cannot overwrite history.

## Design decisions

The platform follows five principles.

- **Landing stays thin.** Land acquires bytes and records what it saw. It does not parse or transform.
- **Python handles input and output.** dbt performs the modeling. Ingest turns fixed-width files into typed raw tables. Joins, filters, scaling, quality gates, and reports live in dbt.
- **Stations are configuration. Elements are metadata.** The station list comes from config, the element set comes from each station's inventory, and the fact stays long.
- **One queue serves narratives.** dbt exposes `ops_narrative_requests`, Python writes outcomes, and dbt reports on them.
- **Every boundary is idempotent.** A retry can repeat a step without duplicating data or losing work.

The key decision for each stage:

| Stage | Decision | Consequence |
|---|---|---|
| Land | Fetch only, content-addressed, conditional GET | Identical bytes never duplicate, and an unchanged source is a no-op |
| Ingest | Append-only raw, ledger keyed by file hash, batched inserts, one transaction per file | Retries skip committed files, memory stays bounded, revisions stay auditable, no partial loads |
| dbt | Layered models, long fact, incremental with periodic full refresh | Business logic stays in dbt, varying element sets need no schema change, and late revisions have a full rebuild |
| Narrate | One `ops_narrative_requests` queue, Python writes outcomes | Retries see the same queue, and selection logic stays in SQL |
| Airflow | One container per stage, daily incremental versus weekly full refresh | Stages are isolated, and the run mode is explicit |

### Stations are configuration

`config/pipeline.yml` contains the target list. `station_ids.py` maps the warehouse `CA0` form to the legacy `CAN` form that NCEI uses in file names. `int_target_stations` derives the station universe from the current observation loads, so no dbt model contains a station ID.

Add a sixth city by adding one target:

```yaml
targets:
  - station_id: CA003012345
    city: Edmonton
    name: Edmonton Intl A
```

Then refresh the config volume with `make up` and trigger a run. Land downloads the new station file, the inventory supplies its element set, and dbt adds the station to the fact and dimensions without a SQL edit.

### Elements are inventory-driven

`int_inventory_current` reads each station's element list from the current inventory file. `int_station_elements` joins that list to `ghcnd_elements`, a seed of descriptions, units, display units, and raw-to-native scales. `dim_station_element` publishes the catalog.

`fct_daily_weather` keeps one row per station, day, and element. A station that reports a new element adds rows, not columns. An element that is missing from the seed still enters the fact with a fallback label, an unknown unit, and a scale of 1. Reports aggregate the long fact at query time. A wide one-row-per-station-day mart would need compile-time column discovery and a model change when element sets diverge.

### One queue for narratives

`ops_narrative_requests` is a contracted view. It returns each station-day that needs a narrative, with a reason of `missing`, `failed`, `superseded`, or `stale`, and stops after `narrative_max_attempts`. The narrate stage reads the view, calls Gemini, validates the text, and writes one row to `narrative.daily_narrative`. A final `refresh` task reports on those outcomes. The view is the only narrative request interface between SQL and Python.

## Data model

![dbt build graph by track and layer: core GHCN, audit, and narrative tracks across staging, intermediate, and mart columns, with refs colored by grain, support, and ops](docs/dbt-dag.svg)

| Layer | Models | Grain or role |
|---|---|---|
| Staging | `stg_ghcnd__*`, `stg_ingest__ledger`, `stg_quality__issues` | Typed views over raw tables |
| Intermediate | `int_source_versions`, `int_observations_current`, `int_inventory_current`, `int_station_elements` | Current file versions, window, inventory |
| Core marts | `fct_daily_weather`, `dim_station`, `dim_date`, `dim_station_element` | Station-day-element fact and dimensions |
| Reports | `rpt_ingest_quality`, `rpt_station_element_coverage`, `rpt_narrative_status` | Consumer-facing reports |
| Ops | `ops_narrative_requests` | Machine interface for narrate |

Marts read intermediate models and other marts, never staging. `rpt_` tables are consumer reports. `ops_` objects are machine interfaces.

`fct_daily_weather` is incremental. Its unique key is `(station_id, observation_date, element)`, and each run reloads the trailing seven days with `delete+insert`. The Sunday full refresh rebuilds the full window.

## Narratives and validation

![Narrative request lifecycle: a station-day is queued with a reason, generated and validated, then current, retried, or exhausted at three attempts](docs/narrative-lifecycle.svg)

The narrate stage reads the request queue newest first. Each request includes the station name, city, date, and the observations that exist for that day, with display units. The prompt asks for two to four sentences and forbids invented values. It also asks the model to call flagged observations provisional.

Generation uses `gemini-3.5-flash-lite` at temperature 0.2. The client spaces calls at `requests_per_minute` (10 by default) to respect the free-tier rate limit. The DAG caps each run at `narrative.max_rows` (50 by default). The cap keeps the task within its 30-minute timeout. The queue holds about 3,500 station-days, and a full drain at 10 calls per minute would take about six hours. It is a per-run batch size, not a total limit. Raise it with the `narrate_limit` parameter or `--conf '{"narrate_limit": 100}'`. Later runs and `make narrate-backfill` process the rest of the queue. The deterministic validator checks that every number in the prose matches an observation or a date part within 0.5. It also checks that the text is not empty and stays under 120 words. The optional LLM validator is off by default.

Each outcome stores the narrative, model, prompt version, input JSON, validation status, issues, and attempt count. `make narrate-supersede` marks rows from an older model or prompt as superseded. A generation failure is reported and the request stays in the queue for the next run. Outputs are also written as JSONL under the outputs volume.

Two narratives from the run used for this README:

> **Calgary, 2026-12-06.** On December 6, 2026, Calgary recorded a high temperature of 8.3 °C and a low of -7.7 °C, with an average temperature of 0.3 °C. Precipitation and snowfall both totaled 0.0 mm. The snow depth observation of 0.0 mm is provisional.

> **Montreal, 2026-12-06.** On 2026-12-06, Montreal recorded a high temperature of 5.7 °C and a low of -3.3 °C, with an average temperature of 1.2 °C. Precipitation for the day totaled 4.8 mm, with 0.0 mm of snow. Winds reached a peak speed of 17.5 m/s from 160.0 degrees.

A full window contains about 3,500 station-days. Use `make narrate-backfill LIMIT=500` outside Airflow to work through the queue faster.

## Data quality

Ingest writes parser anomalies to `quality.issues` with the file hash and line number. In the run used here, the current files had zero parser issues.

dbt runs 108 tests. They cover key uniqueness and nulls, relationships from facts and reports to the station dimension, accepted values, the fact grain, the narrative request grain, JSON validity, and a cross-element check that an unflagged daily maximum is not below the same day's minimum.

Three reports make the state visible:

- `rpt_ingest_quality` lists row counts and issue counts per file version.
- `rpt_station_element_coverage` compares observed days with the days the inventory says are possible.
- `rpt_narrative_status` counts passed, failed, superseded, and pending narratives per day.

Flagged observations stay in the fact with `is_flagged = true`. In that run, 481 PRCP rows, 250 SNOW rows, and 191 SNWD rows were flagged. The prompt asks the model to describe flagged values as provisional.

Coverage was uneven in that run. SNWD had 875 rows, WSFG and WDFG had 2,655 each, TAVG, TMAX, and TMIN had 3,445 each, PRCP had 3,511, and SNOW had 3,510. Vancouver had 703 observed days in the window, and the other four stations had 705.

## Operations

| Command | Does |
|---|---|
| `make up` | Build images, start the cluster, wait for health |
| `make trigger` | Trigger a run with the default branch |
| `make trigger-full` | Trigger a full-refresh run |
| `make bootstrap` | Run fetch, ingest, and `dbt build` outside Airflow for debugging |
| `make narrate-backfill LIMIT=500` | Generate narratives in bulk |
| `make test` | Run the Python tests |
| `make lint` | Run ruff |
| `make logs` | Follow scheduler and dag-processor logs |
| `make clean` | Stop containers and delete volumes |

`window_start` is pinned at 2025-01-01. The scheduled DAG sets `window_end` to the run date. The values in `config/pipeline.yml` and `dbt_project.yml` are the standalone defaults for local builds. Keep `window_start` in sync with the DAG constant.

`make up` copies `config/` into the `weather-config` volume. After you edit `config/pipeline.yml`, run `make up` again so the scheduler and runner containers see the new file.

`make trigger-full` is the full-run path. Do not use Airflow's per-interval backfill with old logical dates. The backfill would use the old date as `window_end` and truncate newer fact rows. Pass `window_end` in the run configuration when you mean it.

`make clean` deletes the cluster's volumes, including the landing store, the warehouse, and the Postgres metadata. The next run fetches the source files again and rebuilds the warehouse.

## Repository layout

| Path | Contents |
|---|---|
| `python/weather_platform/` | Layered package: `domain`, `adapters`, `pipeline`, and the CLI |
| `dags/` | Airflow DAG |
| `dbt/` | dbt project, models, seeds, macros, and tests |
| `config/` | Pipeline configuration |
| `docker/` | Compose file and runner images |
| `docs/` | Architecture diagrams |
| `python/tests/` | Unit tests |

## Tradeoffs

- The dbt model has no consumer beyond narrate. Without a concrete use case, the warehouse follows a general modeling philosophy with staging, intermediate, marts, dimensions, and reports. That keeps the structure reusable, but parts of it are broader than the pipeline needs.
- The fact stays long. Element handling stays dynamic, but reports aggregate and pivot at query time.
- Ingest appends the full station history whenever a file changes. Raw stays auditable and the loader stays simple, but storage and parse time grow with each revision.
- The incremental fact reloads seven days. Runs stay cheap, but revisions older than seven days wait for the Sunday full refresh.
- The DAG runs one task and one run at a time to match DuckDB's single writer. Writes stay safe, but throughput is low.

## What I'd improve with more time

- Replace the full-history append with a delta loader driven by `raw.station_watermark`.
- Make the narrate API calls asynchronous, with concurrent requests behind a shared token bucket. The rate limit would stay full, and a backfill would take far less time.
- Design one small framework for I/O and schema: a single way to read a source, write a table, and declare columns, instead of each stage defining its own.
- Evaluate storing each raw line as text and parsing it in dbt, so raw stays schemaless and parser changes become SQL changes.
- Have a more capable model do the design. I did not have access to Claude or Codex, so the architecture would benefit from a stronger design pass.
