# Canadian Airport Weather Platform

A local data platform that ingests NOAA GHCN-Daily observations for five
Canadian airport stations into DuckDB, models them with dbt across staging,
intermediate and mart layers, and generates daily weather narratives with
Gemini plus a deterministic validation pass.

Everything runs from one machine with `uv`, DuckDB and a Gemini API key. The
station list, observation window, element allowlist and unit map are
configuration, not SQL.

```
UV + Python 3.12 -> ingest -> DuckDB raw -> dbt staging -> intermediate -> marts
                                                              |
                                                              v
                                     Gemini narratives -> validation -> outputs/
```

## Target stations

| Metro | Station | GHCN id | Province |
|---|---|---|---|
| Toronto | Toronto Pearson Intl A | CA006158731 | ON |
| Montreal | Montreal Intl A (Trudeau) | CA007025251 | QC |
| Vancouver | Vancouver Intl A (YVR) | CA001108395 | BC |
| Calgary | Calgary Intl A (YYC) | CA003031092 | AB |
| Ottawa | Ottawa Macdonald-Cartier Intl | CA006106001 | ON |

Observation window: 2023-01-01 to 2024-04-28. Narrative window: 2024-04-22 to
2024-04-28 (the final seven days, 35 station-days).

## Setup

Requirements: `uv` (tested with 0.13.5) and a Google AI Studio key. `uv`
installs Python 3.12 into the project virtualenv, so no system Python change is
needed.

```bash
cp .env.example .env          # paste GEMINI_API_KEY
make setup                    # uv sync --python 3.12 --all-groups
```

`make setup` creates `.venv` and installs DuckDB, dbt-duckdb, PyYAML,
google-genai, python-dotenv and pytest. `.env` is gitignored; `.env.example`
ships with an empty key.

The warehouse path defaults to `data/warehouse/weather.duckdb`. Override it with
`WEATHER_DUCKDB_PATH`; the Makefile exports the variable to both Python and dbt.

## Reproduce

```bash
make all        # data -> dbt -> narratives (limit 10) -> validate
make test       # pytest plus a full dbt build
```

Individual steps:

```bash
make data             # download 9 files, load the raw schema
make dbt              # dbt build: 12 views/models + 3 marts + 26 tests
make narratives       # up to 10 Gemini narratives
make narratives-full  # every narrative in the configured window (35 calls)
make validate         # deterministic validation and pass rate
make export           # write outputs/narratives_sample.{json,md}
```

`make narratives-full` is rate limited to 8 requests per minute, so 35 calls
take about five minutes when quota allows. Generation is idempotent: a rerun
skips rows whose input hash and status are unchanged, and `--force`
regenerates them.

If the free-tier quota runs out mid-run, the generator stops cleanly, leaves the
remaining rows in `status = 'pending'`, and a later run resumes them.

## Architecture

![Architecture](docs/architecture.svg)

- **Ingest** (`weather_platform/ingest.py`) downloads each station file and the
  four metadata files, parses the fixed-width station and inventory formats,
  normalises station ids, and writes nine `raw` tables. Parsing lives in Python
  so it is unit-testable; DuckDB sees typed columns.
- **dbt staging** types the raw tables, converts `YYYYMMDD` to `DATE`, trims
  flags, and turns the `-9999` sentinel into `NULL`.
- **dbt intermediate** applies the quality gate (empty `q_flag`), the configured
  window, the optional element allowlist, and the unit divisors. It also builds
  `int_element_catalog` (targets x inventory) and `int_coverage_gaps`.
- **dbt marts** pivot to one row per station-day. The element columns are
  discovered from `int_element_catalog` at compile time via `run_query`, so the
  mart's shape follows the inventory and the config unit map.
- **Narratives** read `mart_daily_weather`, call Gemini with a structured-output
  schema, and store the prose plus the facts the model says it used.
- **Validation** re-reads the mart and checks every claimed fact.

`mart_daily_weather` is an incremental `delete+insert` table keyed on
`(station_id, obs_date)`. Each run re-reads the trailing seven days of the
intermediate layer, deletes those keys from the target, and inserts the fresh
rows, so a corrected observation propagates without a full rebuild. The other
marts are small enough to rebuild as tables.

## Data source and the NCEI to S3 fallback

The challenge points at `https://www.ncei.noaa.gov/pub/data/ghcn/daily/`. On
this machine that host is unusable: the local network proxy resets its TLS
handshake, so every request fails before the first byte. NOAA publishes the same
files on its public S3 mirror, `https://noaa-ghcn-pds.s3.amazonaws.com`, which
works and serves the identical GHCN v3.35 file set.

`config/pipeline.yml` declares both endpoints in order. Ingest tries NCEI first,
falls back to S3 on a transport error, and caches each file under `data/raw`.
The log shows the source actually used:

```
s3    station CA006158731 -> CA006158731.csv.gz (108,495 bytes)
...
s3    metadata ghcnd-inventory.txt -> ghcnd-inventory.txt (36,415,532 bytes)
```

The S3 `by_station` CSVs are laid out as `csv.gz/by_station/{id}.csv.gz`. Their
current release is headerless; the documented header is still detected if a
release ships one, and that behaviour has a unit test for both cases.

## Station ID normalization for v3.35

The metadata files still use the legacy `CANdddddddd` ids
(`CAN06158731`), while the by-station observation files use `CA0dddddddd`
(`CA006158731`). Ingest normalises the metadata id:

```
CAN + dddddddd  ->  CA0 + dddddddd
CAN06158731     ->  CA006158731
```

The rule is one pure function, verified for all five targets, and applied to
`raw_stations` and `raw_inventory`. `config/pipeline.yml` uses the observation
form, which is what `raw_targets` joins on. No model needs to know about the
legacy form.

## Config-driven stations and elements

`config/pipeline.yml` owns:

- `targets`: metro name and station id
- `window`: observation start and end
- `elements.allowlist`: empty means every element the inventory reports
- `elements.units`: element code to output column, divisor and display unit
- `narratives`: model, window, prompt version, rate limit, retries

At ingest those values become `raw_targets`, `raw_element_allowlist`,
`raw_element_units` and `raw_config`. dbt joins those tables as data. A test
(`tests/test_no_station_literals.py`, itself reading the config) scans every
dbt SQL file and fails if a configured station id or metro name appears.

To add a sixth city, add one block to `targets`:

```yaml
targets:
  - metro: Edmonton
    station_id: CA003012345
```

then rerun `make data && make dbt`. Ingestion downloads the new station file,
the inventory adds whatever elements that station reports, the mart grows the
corresponding columns, and the existing dbt tests cover the new station without
a SQL edit. If the new station reports an element that is not in the unit map,
the catalog labels it `raw` and keeps its values unscaled rather than dropping
the column.

## Data quality

Quality checks run at three points.

**Ingest** fails the run on unparseable dates, a station file with zero rows, a
configured station missing from the metadata, observation rows for an
unconfigured station, or an element with no unit mapping. It reports duplicates,
q-flagged rows, missing values, out-of-window rows, inventory elements with no
observations, and observations absent from the inventory. Measured result:

```
CA006158731 Toronto   rows=25,944  elements=8 range=2013-06-13..2024-04-28 dupes=0 invalid_dates=0 qflag=3 missing=0
CA007025251 Montreal  rows=26,415  elements=8 range=2013-02-18..2024-04-28 dupes=0 invalid_dates=0 qflag=1 missing=0
CA001108395 Vancouver rows=72,041  elements=8 range=1957-01-06..2025-08-24 dupes=0 invalid_dates=0 qflag=8 missing=0
CA003031092 Calgary   rows=27,457  elements=8 range=2012-07-12..2024-04-28 dupes=0 invalid_dates=0 qflag=35 missing=0
CA006106001 Ottawa    rows=28,444  elements=8 range=2011-12-15..2024-04-28 dupes=0 invalid_dates=0 qflag=4 missing=0
```

**dbt tests** (26 data tests, all passing):

- `not_null` / `unique` on the configured targets and station catalog
- no qualified row carries a `q_flag`
- `tmax_c >= tmin_c` on every station-day
- every configured target appears in `mart_daily_weather`
- observed elements are a subset of the station's inventory
- `(station_id, obs_date)` is unique after the pivot
- every mart row falls inside the configured window

**Marts**:

- `mart_data_quality` gives station x element counts: raw rows, q-flagged rows,
  null values, qualified rows, duplicates, days observed versus days in window,
  and the cross-element TMAX/TMIN violation count.
- `int_coverage_gaps` compares inventory year ranges with observed dates.
  `inventory_extends_past_observations` is true for four stations because the
  inventory advertises data through 2026 while observations stop on 2024-04-28.
- `mart_station_catalog` lists each station's element set, observed element
  count and days in the mart.

Measured caveats:

- Four of the five stations end on 2024-04-28. Vancouver's file continues to
  2025-08-24, but the configured window ends on 2024-04-28, so the mart stops
  there for all five.
- `SNWD` is sparse: 107 of 484 window days for Toronto. `WDFG` and `WSFG` cover
  368 of 484. The mart keeps `NULL` rather than interpolating.
- 51 rows across the five files carry a non-empty `q_flag` and are excluded from
  the qualified layer, then counted in `mart_data_quality`.
- The inventory's 2026 end date disagrees with observed data for four stations.
  That gap is surfaced, not hidden.

## Narratives and validation

Generation reads `mart_daily_weather` for the configured narrative window, one
request per station-day. The prompt carries the station name, metro, province,
date and only the measurements present that day, with units. The model is asked
for 2 to 4 sentences and a facts array; `google-genai` returns both through a
Pydantic response schema at temperature 0.2.

Each row stores an input hash over the measurements, model and prompt version.
A rerun skips a row when the hash and `status = 'ok'` still match, so edits to
the mart or prompt invalidate exactly the affected rows. Requests are spaced to
8 per minute, 429 and 5xx responses back off exponentially, and exhausted quota
stops the run with the remaining rows left `pending`.

Validation is deterministic and reads only the warehouse:

- every claimed fact matches the mart value within 0.1 in the element's scaled
  unit, and a claimed element must be a known element
- no element that is `NULL` that day may be cited
- the narrative must name the station or metro and the date
- the narrative must be 2 to 4 sentences

Results are written to `narratives.narrative_validation` and the CLI prints a
per-check and per-narrative pass rate.

### Measured result

The free tier caps this model at 20 generate-content requests per day. The run
below was the day's first, so `make narratives-full` generated 20 of 35
station-days before the API returned `429 RESOURCE_EXHAUSTED`, then stopped
cleanly with 14 rows left `pending` and one transient request failure recorded
as `error`. That is the resumable path working as designed: rerunning
`make narratives-full` the next day picks up the pending rows.

`make validate` over the 20 completed narratives:

```
Validated 20 narrative(s) for gemini-3.5-flash (v1)
  date_mentioned                   20/20 passed
  facts_match_mart                 20/20 passed
  facts_present                    20/20 passed
  no_unobserved_element_cited      20/20 passed
  sentence_count_in_range          20/20 passed
  station_or_metro_mentioned       20/20 passed

Narrative pass rate: 20/20 = 100.0%
```

Three samples from `outputs/narratives_sample.json`:

> **Toronto, 2024-04-24.** On 2024-04-24, Toronto recorded a maximum
> temperature of 9.6 °C and a minimum temperature of 0.5 °C, with an average
> temperature of 5.1 °C. The city saw 0.0 mm of precipitation and 0.0 mm of
> snow during the day. Peak wind gusts reached 48.0 m/s from a direction of
> 34.0 degrees.

> **Vancouver, 2024-04-24.** On April 24, 2024, Vancouver recorded an average
> temperature of 10.5 °C, with a high of 12.1 °C and a low of 8.8 °C. The city
> received 3.3 mm of precipitation and 0.0 mm of snow. Wind gusts reached
> 42.0 m/s from a direction of 31.0 degrees.

> **Calgary, 2024-04-22.** On April 22, 2024, Calgary recorded a maximum
> temperature of 14.6 °C and a minimum temperature of 3.2 °C, with an average
> temperature of 8.9 °C. Total precipitation and snowfall were both 0.0 mm.
> Peak wind gusts reached 58.0 m/s from a direction of 31.0 degrees.

The seven-day window is deliberate: a fresh key can complete all 35 calls, and
a day that has already spent its quota leaves a resumable table rather than a
half-written one.

## Tradeoffs

- **One DuckDB file, no orchestrator.** The whole platform is one `make all`.
  There is no scheduler, retry service or lineage beyond dbt's DAG. That is the
  right scope for a take-home and the wrong scope for production.
- **Compile-time pivot.** Reading `int_element_catalog` with `run_query` keeps
  the mart config-driven, but it couples the mart's compilation to the upstream
  table existing. A dbt build handles that through the DAG; `dbt compile` on an
  empty warehouse does not produce the element columns.
- **Two-step idempotency.** `write_narrative` deletes and reinserts rather than
  using a native upsert, because the DuckDB adapter does not expose a portable
  one. A unique index on `(station_id, obs_date, model, prompt_version)` keeps
  the key honest.
- **Seven-day narrative window.** A month of narratives would be 150 calls at 8
  requests per minute, which spends the free-tier quota for little extra
  evidence. The window is a config value.
- **Validation trusts the facts array.** It checks the values the model says it
  used, not every number in the prose. A prose-only number check needs an
  extraction pass; that is listed below.
- **NCEI is untested in practice.** The fallback is a first-class config entry,
  but on this machine NCEI never answers, so only the S3 path is exercised.

## What I would improve with more time

- Add Airflow or Dagster and run the same three Makefile stages as tasks, with
  ingest -> dbt -> narratives -> validate dependencies and retries.
- Extract every number from the narrative prose, not just the facts array, and
  validate those too. That closes the gap between claimed and written facts.
- Move narrative generation to async workers with a shared token bucket, so the
  per-minute quota is used across the whole window rather than serially.
- Add dbt `exposures` for the narrative tables and a source freshness check on
  the downloaded files.
- Freeze a small slice of the GHCN files as test fixtures and run dbt against
  it in CI, so the SQL is exercised without network access.
- Add a contract test that a synthetic sixth station flows from config to mart
  with zero SQL changes, instead of relying on the static literal scan.
- Store narrative prompts and raw model responses for auditability.
- Replace the trailing-seven-day incremental filter with a watermark table so
  late corrections older than seven days are also picked up.
