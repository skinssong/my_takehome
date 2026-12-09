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

Observation window: 2025-01-01 to 2026-12-06. Narrative window: 2026-12-03 to
2026-12-06 (the final four days, 20 station-days).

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
make narratives-full  # every narrative in the configured window (20 calls)
make validate         # deterministic validation and pass rate
make export           # write outputs/narratives_sample.{json,md}
```

`make narratives-full` is rate limited to 8 requests per minute, so 20 calls
take about three minutes when quota allows. Generation is idempotent: a rerun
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

The challenge points at `https://www.ncei.noaa.gov/pub/data/ghcn/daily/`. NCEI is
the primary source and is what the current build uses. Its by_station directory
still names the files with the legacy `CAN` id (`CAN06158731.csv.gz`), and the
rows inside use the same legacy id; ingestion normalises both.

NOAA also publishes the same files on its public S3 mirror,
`https://noaa-ghcn-pds.s3.amazonaws.com`, which serves re-keyed `CA0` files. That
copy is stale: four of the five station files end on 2024-04-28 where the NCEI
files run through 2026-12-06. The mirror stays configured as a fallback for
networks where NCEI is blocked, but NCEI is the better source whenever it
answers.

`config/pipeline.yml` declares both endpoints in order. Ingest tries NCEI first,
falls back to S3 on a transport error, and caches each file under `data/raw`.
The log shows the source actually used:

```
ncei  station CA006158731 -> CA006158731.csv.gz (143,781 bytes)
...
ncei  metadata ghcnd-inventory.txt -> ghcnd-inventory.txt (36,415,532 bytes)
```

The current release ships headerless by_station files. The documented header is
still detected if a release includes one, and that behaviour has a unit test for
both cases.

## Station ID normalization for v3.35

The metadata files and the NCEI by_station file names still use the legacy
`CANdddddddd` ids (`CAN06158731`), while the row ids in the re-keyed S3 copies
use `CA0dddddddd` (`CA006158731`). Config uses the `CA0` form. Both directions
live in one module:

```
CAN + dddddddd  ->  CA0 + dddddddd    normalize_station_id
CA0 + dddddddd  ->  CAN + dddddddd    legacy_station_id (URL construction)
```

Ingestion normalises every observation row and every metadata row, so the
warehouse, config and dbt joins all speak the `CA0` form. The downloader uses
`legacy_station_id` to build the NCEI file name. No model needs to know about
the legacy form.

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
CA006158731 Toronto   rows=34,289  elements=8 range=2013-06-13..2026-12-06 dupes=0 invalid_dates=0 qflag=1 missing=0
CA007025251 Montreal  rows=35,022  elements=8 range=2013-02-18..2026-12-06 dupes=0 invalid_dates=0 qflag=0 missing=0
CA001108395 Vancouver rows=77,683  elements=8 range=1957-01-06..2026-12-06 dupes=0 invalid_dates=0 qflag=8 missing=0
CA003031092 Calgary   rows=36,614  elements=8 range=2012-07-21..2026-12-06 dupes=0 invalid_dates=0 qflag=41 missing=0
CA006106001 Ottawa    rows=38,431  elements=8 range=2011-12-15..2026-12-06 dupes=0 invalid_dates=0 qflag=3 missing=0
```

**dbt tests** (26 data tests, all passing; 41 of 41 nodes successful):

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
  `inventory_extends_past_observations` is false for every station element with
  the NCEI files, because both the inventory and the observations run through
  2026. The check still runs and would flag the mismatch if a stale fallback
  copy answered.
- `mart_station_catalog` lists each station's element set, observed element
  count and days in the mart.

Measured caveats:

- The mart covers 2025-01-01 to 2026-12-06, 705 days per station and 3,523
  station-days in total.
- `SNWD` is sparse: 11 of 705 window days for Vancouver, 174 for Toronto, 219
  for Montreal, 233 for Calgary and 236 for Ottawa. `WDFG` and `WSFG` cover 445
  to 583 days depending on station. The mart keeps `NULL` rather than
  interpolating.
- 53 rows across the five files carry a non-empty `q_flag` over their full
  history. Three of those fall inside the configured window and are excluded
  from the qualified layer, then counted in `mart_data_quality`.
- The stale S3 fallback would shorten four stations to 2024-04-28 and trigger
  the coverage-gap check. The current NCEI run does not.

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

The free tier allows 20 generate-content requests per day per model. The
configured four-day window is exactly 20 station-days, so `make narratives-full`
completes in one run. This build used `gemini-3.5-flash-lite`; `gemini-3.5-flash`
had already spent its daily quota.

`make validate` over the 20 narratives:

```
Validated 20 narrative(s) for gemini-3.5-flash-lite (v1)
  date_mentioned                   20/20 passed
  facts_match_mart                 20/20 passed
  facts_present                    20/20 passed
  no_unobserved_element_cited      20/20 passed
  sentence_count_in_range          20/20 passed
  station_or_metro_mentioned       20/20 passed

Narrative pass rate: 20/20 = 100.0%
```

Three samples from `outputs/narratives_sample.json`:

> **Calgary, 2026-12-03.** In Calgary on 2026-12-03, temperatures ranged from a
> maximum of 7.8 °C to a minimum of -2.4 °C, with an average of 2.7 °C. There
> was no precipitation or snowfall recorded, but the snow depth stood at 40.0
> mm alongside a peak gust direction of 280.0 degrees and a peak gust speed of
> 12.5 m/s.

> **Montreal, 2026-12-04.** On December 4, 2026, Montreal experienced a maximum
> temperature of 7.1 °C and a minimum temperature of -1.8 °C, with an average
> temperature of 2.7 °C. Total precipitation reached 0.4 mm while snowfall was
> 0.0 mm. Wind gust data recorded a direction of 350.0 degrees and a speed of
> 9.7 m/s.

> **Toronto, 2026-12-04.** On December 4, 2026, Toronto experienced a high
> temperature of 10.3 °C and a low of 3.5 °C, with an average temperature of
> 6.9 °C. Rainfall totalled 7.3 mm, while snowfall was recorded at 0.0 mm.
> Additionally, the day saw a gust wind direction of 110.0 degrees and a peak
> wind gust speed of 13.3 m/s.

The window is a config value. Widening it is safe: generation is resumable, so
a day that spends its quota leaves the remaining rows `pending` rather than
failing the run.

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
- **Four-day narrative window.** The free tier allows 20 requests per day per
  model, so the window is 20 station-days. A month of narratives would be 150
  calls and several days of quota for little extra evidence. The window is a
  config value and a wider one resumes cleanly.
- **Validation trusts the facts array.** It checks the values the model says it
  used, not every number in the prose. A prose-only number check needs an
  extraction pass; that is listed below.
- **Source duality.** NCEI names files with the legacy id and serves the current
  data; the S3 mirror is re-keyed and stale. The fallback helps only where NCEI
  is blocked, and it answers with older data, so the ingest log records which
  endpoint served each file.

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
