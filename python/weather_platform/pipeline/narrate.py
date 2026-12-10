"""The narrate stage: read the dbt request queue, generate, and write outcomes back."""

import json
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path

import duckdb

from weather_platform.adapters.config import Narrative
from weather_platform.adapters.gemini import GeminiError, Generator
from weather_platform.adapters.store import safe_run_id, write_text
from weather_platform.adapters.warehouse import ensure_schemas, stamp
from weather_platform.domain.narratives import (
    Failure,
    NarrativeError,
    NarrativeResult,
    NarrativeRun,
    Request,
    Validation,
    build_prompt,
    build_validation_prompt,
    parse_llm_validation,
    validate_narrative,
)
from weather_platform.domain.tables import NARRATIVES


def validate_with_llm(
    generate: Callable[..., str],
    request: Request,
    narrative: str,
    model: str,
) -> Validation:
    try:
        text = generate(
            build_validation_prompt(request, narrative),
            model=model,
            temperature=0.0,
            json_mode=True,
        )
    except (NarrativeError, GeminiError) as exc:
        return Validation(False, (f"LLM validator failed: {exc}",), model)
    return parse_llm_validation(text, model)


def ensure_schema(conn: duckdb.DuckDBPyConnection) -> None:
    ensure_schemas(conn)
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
    return [Request.from_row(row, cities) for row in rows]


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


def _write_jsonl(
    results: list[NarrativeResult],
    output_dir: Path,
    run_id: str | None,
    now: datetime | None,
) -> Path | None:
    if not results:
        return None
    identifier = run_id or stamp(now).strftime("%Y%m%dT%H%M%SZ")
    path = output_dir / f"{safe_run_id(identifier)}.jsonl"
    text = "".join(json.dumps(result.to_dict(), sort_keys=True) + "\n" for result in results)
    write_text(path, text)
    return path


def _insert_narrative(conn: duckdb.DuckDBPyConnection, result: NarrativeResult) -> None:
    if result.validation.validator == "skipped":
        status = "skipped"
    else:
        status = "passed" if result.validation.passed else "failed"
    conn.execute(
        NARRATIVES.upsert,
        NARRATIVES.row(
            {
                "station_id": result.request.station_id,
                "observation_date": result.request.observation_date,
                "city": result.request.city,
                "station_name": result.request.station_name,
                "narrative": result.narrative,
                "model": result.model,
                "prompt_version": result.prompt_version,
                "generated_at": result.generated_at,
                "input_json": result.request.context_json,
                "validation_status": status,
                "validation_issues": json.dumps(list(result.validation.issues)),
                "validator_model": result.validation.validator,
                "validated_at": result.generated_at,
                "attempts": result.request.attempts + 1,
            }
        ),
    )


def run(
    conn: duckdb.DuckDBPyConnection,
    narrative: Narrative,
    cities: Mapping[str, str],
    generator: Generator,
    *,
    limit: int | None = None,
    output_dir: Path | None = None,
    run_id: str | None = None,
    now: datetime | None = None,
    validate_llm: bool = False,
) -> NarrativeRun:
    ensure_schema(conn)
    requests = read_requests(conn, narrative, cities, limit=limit)
    generated_at = stamp(now)
    results: list[NarrativeResult] = []
    failures: list[Failure] = []

    for request in requests:
        try:
            result = generate_one(
                request,
                narrative,
                generator,
                validate_llm=validate_llm,
                generated_at=generated_at,
            )
        except (NarrativeError, GeminiError) as exc:
            failures.append(Failure(request.station_id, request.observation_date, str(exc)))
            continue
        _insert_narrative(conn, result)
        results.append(result)

    output_path = _write_jsonl(
        results,
        output_dir or narrative.output_root / "narratives",
        run_id,
        now,
    )
    return NarrativeRun(tuple(results), tuple(failures), output_path)


def generate_one(
    request: Request,
    narrative: Narrative,
    generator: Generator,
    *,
    validate_llm: bool = False,
    generated_at: datetime,
) -> NarrativeResult:
    text = generator.generate(
        build_prompt(request),
        model=narrative.model,
        temperature=narrative.temperature,
    )

    checks: list[Validation] = []
    if narrative.validator.enabled:
        checks.append(validate_narrative(request, text))
    if validate_llm or narrative.validator.llm:
        checks.append(
            validate_with_llm(generator.generate, request, text, narrative.validator.model)
        )

    if checks:
        issues = tuple(issue for check in checks for issue in check.issues)
        validation = Validation(
            all(check.passed for check in checks),
            issues,
            "+".join(check.validator for check in checks),
        )
    else:
        validation = Validation(True, (), "skipped")

    return NarrativeResult(
        request,
        text,
        validation,
        narrative.model,
        narrative.prompt_version,
        generated_at,
    )
