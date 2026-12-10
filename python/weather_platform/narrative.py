"""Generate daily weather narratives from the dbt request queue with Gemini."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Protocol

import duckdb
from dotenv import load_dotenv
from google import genai
from google.genai import errors as genai_errors
from google.genai import types as genai_types

from .config import ConfigError, Narrative, load_config
from .landing import safe_run_id
from .schema import Column, Table

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
NUMBER = re.compile(r"(?<![\d-])-?\d+(?:\.\d+)?")

NARRATIVES = Table(
    "narrative.daily_narrative",
    (
        Column("station_id", "VARCHAR"),
        Column("observation_date", "DATE"),
        Column("city", "VARCHAR"),
        Column("station_name", "VARCHAR"),
        Column("narrative", "VARCHAR"),
        Column("model", "VARCHAR"),
        Column("prompt_version", "INTEGER"),
        Column("generated_at", "TIMESTAMP"),
        Column("input_json", "VARCHAR"),
        Column("validation_status", "VARCHAR"),
        Column("validation_issues", "VARCHAR"),
        Column("validator_model", "VARCHAR"),
        Column("validated_at", "TIMESTAMP"),
        Column("attempts", "INTEGER"),
    ),
    key=("station_id", "observation_date"),
)


class NarrativeError(RuntimeError):
    pass


@dataclass(frozen=True)
class Observation:
    value: float
    unit: str
    flagged: bool


@dataclass(frozen=True)
class StationDay:
    station_id: str
    city: str
    station_name: str
    observation_date: date
    observations: Mapping[str, Observation]

    def context(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "city": self.city,
            "station_name": self.station_name,
            "date": self.observation_date.isoformat(),
            "observations": {
                element: {
                    "value": observation.value,
                    "unit": observation.unit,
                    "flagged": observation.flagged,
                }
                for element, observation in sorted(self.observations.items())
            },
        }


@dataclass(frozen=True)
class Request:
    station_id: str
    observation_date: date
    city: str
    station_name: str
    context_json: str
    observations: Mapping[str, Observation]
    reason: str
    attempts: int

    def station_day(self) -> StationDay:
        return StationDay(
            station_id=self.station_id,
            city=self.city,
            station_name=self.station_name,
            observation_date=self.observation_date,
            observations=self.observations,
        )


@dataclass(frozen=True)
class Validation:
    passed: bool
    issues: tuple[str, ...]
    validator: str


@dataclass(frozen=True)
class NarrativeResult:
    station_day: StationDay
    narrative: str
    validation: Validation
    model: str
    prompt_version: int
    generated_at: datetime


@dataclass(frozen=True)
class Failure:
    station_id: str
    observation_date: date
    error: str


@dataclass(frozen=True)
class NarrativeRun:
    results: tuple[NarrativeResult, ...]
    failures: tuple[Failure, ...]
    output_path: Path | None


class Generator(Protocol):
    def generate(
        self, prompt: str, *, model: str, temperature: float, json_mode: bool = False
    ) -> str: ...


def build_prompt(station_day: StationDay) -> str:
    context = json.dumps(station_day.context(), indent=2, sort_keys=True)
    return (
        "You write concise daily weather narratives for Canadian airports.\n"
        "Use only the observations in the JSON below. Do not invent values, "
        "elements, dates, or conditions.\n"
        "Write 2 to 4 sentences of plain prose, with no title, heading, or bullets.\n"
        "Include the high and low temperature and precipitation when they are available.\n"
        "Use the units shown in the JSON. If an observation is flagged, say it is provisional.\n"
        "\n"
        f"Station: {station_day.city} ({station_day.station_name})\n"
        f"Date: {station_day.observation_date.isoformat()}\n"
        f"Observations:\n{context}\n"
        "\n"
        "Return only the narrative."
    )


def build_validation_prompt(station_day: StationDay, narrative: str) -> str:
    context = json.dumps(station_day.context(), indent=2, sort_keys=True)
    return (
        "You are a strict fact-checker for weather narratives.\n"
        "Compare the narrative with the observations JSON. Flag any number, element, "
        "date, or weather claim that the observations do not support, and flag a missing "
        "high, low, or precipitation when those observations exist.\n"
        'Return JSON with exactly this shape: {"grounded": true, "issues": []}.\n'
        "\n"
        f"Narrative:\n{narrative}\n"
        "\n"
        f"Observations:\n{context}"
    )


def validate_narrative(station_day: StationDay, narrative: str) -> Validation:
    issues: list[str] = []
    text = narrative.strip()
    if not text:
        issues.append("narrative is empty")
    if len(text.split()) > 120:
        issues.append("narrative exceeds 120 words")

    day = station_day.observation_date
    allowed = [observation.value for observation in station_day.observations.values()]
    allowed.extend([float(day.year), float(day.month), float(day.day)])
    normalized = text.replace("−", "-")
    for token in NUMBER.findall(normalized):
        value = float(token)
        if not any(abs(value - candidate) <= 0.5 for candidate in allowed):
            issues.append(f"unsupported number: {token}")

    unique = list(dict.fromkeys(issues))
    return Validation(not unique, tuple(unique), "deterministic")


def parse_llm_validation(text: str, model: str) -> Validation:
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        return Validation(False, (f"validator returned invalid JSON: {exc}",), model)
    if not isinstance(data, dict) or not isinstance(data.get("grounded"), bool):
        return Validation(False, ("validator returned an unexpected shape",), model)
    raw_issues = data.get("issues", [])
    if not isinstance(raw_issues, list):
        return Validation(False, ("validator returned an unexpected issues field",), model)
    issues = tuple(str(issue) for issue in raw_issues)
    if not data["grounded"] and not issues:
        issues = ("validator marked the narrative as not grounded",)
    return Validation(data["grounded"] and not issues, issues, model)


def validate_with_llm(
    generate: Callable[..., str],
    station_day: StationDay,
    narrative: str,
    model: str,
) -> Validation:
    try:
        text = generate(
            build_validation_prompt(station_day, narrative),
            model=model,
            temperature=0.0,
            json_mode=True,
        )
    except NarrativeError as exc:
        return Validation(False, (f"LLM validator failed: {exc}",), model)
    return parse_llm_validation(text, model)


def ensure_schema(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute("create schema if not exists narrative")
    columns = {
        row[0]
        for row in conn.execute(
            """
            select column_name
            from information_schema.columns
            where table_schema = 'narrative' and table_name = 'daily_narrative'
            """
        ).fetchall()
    }
    if columns and "attempts" not in columns:
        _migrate_narratives(conn)
    conn.execute(NARRATIVES.ddl)


def _migrate_narratives(conn: duckdb.DuckDBPyConnection) -> None:
    """Collapse the legacy version-keyed table into one row per station-day."""
    conn.execute("alter table narrative.daily_narrative rename to daily_narrative_legacy")
    conn.execute(NARRATIVES.ddl)
    conn.execute(
        """
        insert into narrative.daily_narrative
        select
            station_id,
            observation_date,
            city,
            station_name,
            narrative,
            model,
            prompt_version,
            generated_at,
            input_json,
            validation_status,
            validation_issues,
            validator_model,
            validated_at,
            0,
        from (
            select
                *,
                row_number() over (
                    partition by station_id, observation_date
                    order by generated_at desc
                ) as row_version,
            from narrative.daily_narrative_legacy
        )
        where row_version = 1
        """
    )
    conn.execute("drop table narrative.daily_narrative_legacy")


def _request(row: tuple[Any, ...], cities: Mapping[str, str]) -> Request:
    station_id, observation_date, station_name, context_json, reason, attempts = row
    context = json.loads(context_json)
    station_name = station_name or str(context.get("station_name") or station_id)
    return Request(
        station_id=station_id,
        observation_date=observation_date,
        city=cities.get(station_id) or station_name,
        station_name=station_name,
        context_json=context_json,
        observations={
            element: Observation(
                round(float(item["value"]), 1),
                str(item["unit"]),
                bool(item["flagged"]),
            )
            for element, item in context["observations"].items()
        },
        reason=reason,
        attempts=int(attempts),
    )


def read_requests(
    conn: duckdb.DuckDBPyConnection,
    narrative: Narrative,
    cities: Mapping[str, str],
    *,
    limit: int | None = None,
) -> list[Request]:
    limit = narrative.max_rows if limit is None else limit
    if limit < 1:
        raise NarrativeError("limit must be at least 1")
    try:
        rows = conn.execute(
            """
            select
                station_id,
                observation_date,
                station_name,
                context_json,
                reason,
                attempts,
            from main_marts.ops_narrative_requests
            order by observation_date desc, station_id
            limit ?
            """,
            [limit],
        ).fetchall()
    except duckdb.CatalogException as exc:
        raise NarrativeError(
            "main_marts.ops_narrative_requests does not exist; run dbt build first"
        ) from exc
    return [_request(row, cities) for row in rows]


def supersede(conn: duckdb.DuckDBPyConnection, narrative: Narrative) -> int:
    ensure_schema(conn)
    outdated = "model <> ? or prompt_version <> ?"
    count = conn.execute(
        f"""
        select count(*)
        from narrative.daily_narrative
        where ({outdated}) and validation_status <> 'superseded'
        """,
        [narrative.model, narrative.prompt_version],
    ).fetchone()
    conn.execute(
        f"""
        update narrative.daily_narrative
        set validation_status = 'superseded'
        where {outdated}
        """,
        [narrative.model, narrative.prompt_version],
    )
    return int(count[0]) if count else 0


def _stamp(now: datetime | None) -> datetime:
    return (now or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)


def _record(result: NarrativeResult) -> dict[str, Any]:
    return {
        "station_id": result.station_day.station_id,
        "observation_date": result.station_day.observation_date.isoformat(),
        "city": result.station_day.city,
        "station_name": result.station_day.station_name,
        "narrative": result.narrative,
        "model": result.model,
        "prompt_version": result.prompt_version,
        "generated_at": result.generated_at.isoformat(),
        "validation": {
            "passed": result.validation.passed,
            "issues": list(result.validation.issues),
            "validator": result.validation.validator,
        },
        "input": result.station_day.context(),
    }


def _write_jsonl(
    results: list[NarrativeResult],
    output_dir: Path,
    run_id: str | None,
    now: datetime | None,
) -> Path | None:
    if not results:
        return None
    output_dir.mkdir(parents=True, exist_ok=True)
    identifier = run_id or _stamp(now).strftime("%Y%m%dT%H%M%SZ")
    path = output_dir / f"{safe_run_id(identifier)}.jsonl"
    fd, name = tempfile.mkstemp(dir=output_dir, suffix=".jsonl")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            for result in results:
                handle.write(json.dumps(_record(result), sort_keys=True) + "\n")
        os.replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise
    return path


def _insert_narrative(
    conn: duckdb.DuckDBPyConnection, result: NarrativeResult, request: Request
) -> None:
    if result.validation.validator == "skipped":
        status = "skipped"
    else:
        status = "passed" if result.validation.passed else "failed"
    conn.execute(
        NARRATIVES.upsert,
        NARRATIVES.row(
            {
                "station_id": result.station_day.station_id,
                "observation_date": result.station_day.observation_date,
                "city": result.station_day.city,
                "station_name": result.station_day.station_name,
                "narrative": result.narrative,
                "model": result.model,
                "prompt_version": result.prompt_version,
                "generated_at": result.generated_at,
                "input_json": request.context_json,
                "validation_status": status,
                "validation_issues": json.dumps(list(result.validation.issues)),
                "validator_model": result.validation.validator,
                "validated_at": result.generated_at,
                "attempts": request.attempts + 1,
            }
        ),
    )


def generate_narratives(
    conn: duckdb.DuckDBPyConnection,
    narrative: Narrative,
    cities: Mapping[str, str],
    generator: Generator,
    *,
    limit: int | None = None,
    output_dir: Path | None = None,
    run_id: str | None = None,
    now: datetime | None = None,
    sleep: Callable[[float], None] = time.sleep,
    validate_llm: bool = False,
) -> NarrativeRun:
    ensure_schema(conn)
    requests = read_requests(conn, narrative, cities, limit=limit)
    stamp = _stamp(now)
    delay = 60.0 / narrative.requests_per_minute
    calls = 0

    def call(prompt: str, *, model: str, temperature: float, json_mode: bool = False) -> str:
        nonlocal calls
        if calls:
            sleep(delay)
        calls += 1
        return generator.generate(prompt, model=model, temperature=temperature, json_mode=json_mode)

    llm_enabled = validate_llm or narrative.validator.llm
    results: list[NarrativeResult] = []
    failures: list[Failure] = []
    for request in requests:
        station_day = request.station_day()
        try:
            text = call(
                build_prompt(station_day),
                model=narrative.model,
                temperature=narrative.temperature,
            )
        except NarrativeError as exc:
            failures.append(Failure(station_day.station_id, station_day.observation_date, str(exc)))
            continue

        checks: list[Validation] = []
        if narrative.validator.enabled:
            checks.append(validate_narrative(station_day, text))
        if llm_enabled:
            checks.append(validate_with_llm(call, station_day, text, narrative.validator.model))
        if checks:
            issues = tuple(issue for check in checks for issue in check.issues)
            validation = Validation(
                all(check.passed for check in checks),
                issues,
                "+".join(check.validator for check in checks),
            )
        else:
            validation = Validation(True, (), "skipped")

        result = NarrativeResult(
            station_day,
            text,
            validation,
            narrative.model,
            narrative.prompt_version,
            stamp,
        )
        _insert_narrative(conn, result, request)
        results.append(result)

    output_path = _write_jsonl(
        results,
        output_dir or narrative.output_root / "narratives",
        run_id,
        now,
    )
    return NarrativeRun(tuple(results), tuple(failures), output_path)


def _api_key() -> str:
    env_file = os.environ.get("WEATHER_ENV_FILE")
    if env_file:
        load_dotenv(env_file, override=False)
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        raise NarrativeError(
            "GEMINI_API_KEY is not set; provide it in the environment or in WEATHER_ENV_FILE"
        )
    return key


def _status(exc: genai_errors.APIError) -> int | None:
    try:
        return int(getattr(exc, "code", None))
    except (TypeError, ValueError):
        return None


class GeminiClient:
    def __init__(
        self,
        api_key: str,
        *,
        attempts: int = 3,
        backoff_seconds: float = 2.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._client = genai.Client(api_key=api_key)
        self.attempts = attempts
        self.backoff_seconds = backoff_seconds
        self._sleep = sleep

    def generate(
        self, prompt: str, *, model: str, temperature: float, json_mode: bool = False
    ) -> str:
        config = genai_types.GenerateContentConfig(
            temperature=temperature,
            response_mime_type="application/json" if json_mode else "text/plain",
        )
        cause: BaseException | None = None
        for attempt in range(1, self.attempts + 1):
            try:
                response = self._client.models.generate_content(
                    model=model, contents=prompt, config=config
                )
            except genai_errors.APIError as exc:
                if _status(exc) in RETRYABLE_STATUS and attempt < self.attempts:
                    cause = exc
                    self._sleep(self.backoff_seconds * 2 ** (attempt - 1))
                    continue
                raise NarrativeError(f"Gemini request failed: {exc}") from exc
            except ValueError as exc:
                raise NarrativeError(f"Gemini request failed: {exc}") from exc
            try:
                text = response.text
            except ValueError as exc:
                raise NarrativeError("Gemini returned no text") from exc
            if not text or not text.strip():
                raise NarrativeError("Gemini returned an empty response")
            return text.strip()
        raise NarrativeError(f"Gemini request failed after {self.attempts} attempts: {cause}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate daily weather narratives with Gemini.")
    parser.add_argument("command", choices=["narrate"])
    parser.add_argument(
        "--config",
        default=os.environ.get("WEATHER_CONFIG", "/app/config/pipeline.yml"),
    )
    parser.add_argument(
        "--warehouse",
        default=os.environ.get("WEATHER_DUCKDB_PATH", "/data/warehouse/weather.duckdb"),
    )
    parser.add_argument("--limit", type=int)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--validate-llm", action="store_true")
    parser.add_argument(
        "--supersede",
        action="store_true",
        help="Mark narratives produced by other models or prompt versions as superseded.",
    )
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)
        narrative = config.narrative
        cities = {target.station_id: target.city or target.name for target in config.targets}
        conn = duckdb.connect(args.warehouse)
    except (ConfigError, duckdb.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    try:
        if args.supersede:
            count = supersede(conn, narrative)
            print(
                f"superseded {count} narrative(s) not matching "
                f"model {narrative.model} prompt {narrative.prompt_version}"
            )
            return 0

        if args.dry_run:
            requests = read_requests(conn, narrative, cities, limit=args.limit)
            print(f"model {narrative.model} prompt {narrative.prompt_version}")
            print(f"{len(requests)} request(s) pending")
            if requests:
                print(build_prompt(requests[0].station_day()))
            return 0

        generator = GeminiClient(_api_key())
        run = generate_narratives(
            conn,
            narrative,
            cities,
            generator,
            limit=args.limit,
            output_dir=args.output_dir,
            validate_llm=args.validate_llm,
        )
    except (NarrativeError, duckdb.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        conn.close()

    failed_validation = [result for result in run.results if not result.validation.passed]
    print(f"model {narrative.model} prompt {narrative.prompt_version}")
    print(f"{len(run.results)} narrative(s) generated, {len(run.failures)} failed")
    print(
        f"validation: {len(run.results) - len(failed_validation)} passed, "
        f"{len(failed_validation)} failed"
    )
    if run.output_path:
        print(f"wrote {run.output_path}")
    for failure in run.failures:
        print(
            f"failed {failure.station_id} {failure.observation_date}: {failure.error}",
            file=sys.stderr,
        )
    for result in failed_validation:
        print(
            f"validation failed {result.station_day.station_id} "
            f"{result.station_day.observation_date}: " + "; ".join(result.validation.issues),
            file=sys.stderr,
        )
    return 1 if run.failures or failed_validation else 0


if __name__ == "__main__":
    raise SystemExit(main())
