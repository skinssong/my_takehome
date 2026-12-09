"""DuckDB access for narratives: mart reads and narrative/validation writes."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import duckdb

from ..config import PipelineConfig


@dataclass(frozen=True)
class ElementMeta:
    element: str
    column_name: str
    unit: str


@dataclass(frozen=True)
class StationDay:
    station_id: str
    metro: str
    station_name: str
    province: str
    obs_date: date
    measurements: tuple[tuple[str, float, str], ...]


@dataclass(frozen=True)
class NarrativeRow:
    station_id: str
    obs_date: date
    metro: str
    model: str
    prompt_version: str
    input_hash: str
    narrative: str
    facts_json: str
    status: str
    attempts: int
    error: str | None
    generated_at: datetime | None


NARRATIVE_KEY = ("station_id", "obs_date", "model", "prompt_version")

SCHEMA_DDL = """
CREATE SCHEMA IF NOT EXISTS narratives;
CREATE TABLE IF NOT EXISTS narratives.narratives (
    station_id VARCHAR,
    obs_date DATE,
    metro VARCHAR,
    model VARCHAR,
    prompt_version VARCHAR,
    input_hash VARCHAR,
    narrative VARCHAR,
    facts_json VARCHAR,
    status VARCHAR,
    attempts INTEGER,
    error VARCHAR,
    generated_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS narratives.narrative_validation (
    station_id VARCHAR,
    obs_date DATE,
    model VARCHAR,
    prompt_version VARCHAR,
    check_name VARCHAR,
    passed BOOLEAN,
    detail VARCHAR,
    checked_at TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS narratives_key
    ON narratives.narratives (station_id, obs_date, model, prompt_version);
CREATE UNIQUE INDEX IF NOT EXISTS narrative_validation_key
    ON narratives.narrative_validation
    (station_id, obs_date, model, prompt_version, check_name);
"""


def connect(path: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(path), read_only=read_only)


def ensure_schema(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(SCHEMA_DDL)


def element_meta(connection: duckdb.DuckDBPyConnection) -> dict[str, ElementMeta]:
    rows = connection.execute(
        "select element, column_name, unit from raw.raw_element_units order by ordinal"
    ).fetchall()
    return {
        element: ElementMeta(element=element, column_name=column_name, unit=unit)
        for element, column_name, unit in rows
    }


def load_station_days(
    connection: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    start: date,
    end: date,
) -> list[StationDay]:
    cursor = connection.execute(
        """
        select * from marts.mart_daily_weather
        where obs_date between ? and ?
        order by obs_date, metro
        """,
        [start, end],
    )
    columns = [description[0] for description in cursor.description]
    rows = cursor.fetchall()
    meta = element_meta(connection)
    # Only elements that are actually columns of the mart can be reported.
    present = {
        element: value
        for element, value in meta.items()
        if value.column_name in columns
    }

    station_days: list[StationDay] = []
    for row in rows:
        record = dict(zip(columns, row, strict=True))
        measurements = tuple(
            (element, float(record[item.column_name]), item.unit)
            for element, item in present.items()
            if record.get(item.column_name) is not None
        )
        station_days.append(
            StationDay(
                station_id=record["station_id"],
                metro=record["metro"],
                station_name=record["station_name"],
                province=record["province"],
                obs_date=record["obs_date"],
                measurements=measurements,
            )
        )
    return station_days


def load_narrative(
    connection: duckdb.DuckDBPyConnection,
    station_id: str,
    obs_date: date,
    model: str,
    prompt_version: str,
) -> NarrativeRow | None:
    row = connection.execute(
        """
        select station_id, obs_date, metro, model, prompt_version, input_hash,
               narrative, facts_json, status, attempts, error, generated_at
        from narratives.narratives
        where station_id = ? and obs_date = ? and model = ? and prompt_version = ?
        """,
        [station_id, obs_date, model, prompt_version],
    ).fetchone()
    if row is None:
        return None
    return NarrativeRow(*row)


def write_narrative(
    connection: duckdb.DuckDBPyConnection,
    *,
    station_id: str,
    obs_date: date,
    metro: str,
    model: str,
    prompt_version: str,
    input_hash: str,
    narrative: str | None,
    facts_json: str | None,
    status: str,
    attempts: int,
    error: str | None,
) -> None:
    connection.execute(
        """
        delete from narratives.narratives
        where station_id = ? and obs_date = ? and model = ? and prompt_version = ?
        """,
        [station_id, obs_date, model, prompt_version],
    )
    connection.execute(
        """
        insert into narratives.narratives values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            station_id,
            obs_date,
            metro,
            model,
            prompt_version,
            input_hash,
            narrative,
            facts_json,
            status,
            attempts,
            error,
            datetime.now() if status in {"ok", "error"} else None,
        ],
    )


def load_narratives(
    connection: duckdb.DuckDBPyConnection,
    start: date,
    end: date,
    model: str,
    prompt_version: str,
) -> list[NarrativeRow]:
    rows = connection.execute(
        """
        select station_id, obs_date, metro, model, prompt_version, input_hash,
               narrative, facts_json, status, attempts, error, generated_at
        from narratives.narratives
        where obs_date between ? and ? and model = ? and prompt_version = ?
        order by obs_date, metro
        """,
        [start, end, model, prompt_version],
    ).fetchall()
    return [NarrativeRow(*row) for row in rows]


def replace_validation(
    connection: duckdb.DuckDBPyConnection,
    *,
    station_id: str,
    obs_date: date,
    model: str,
    prompt_version: str,
    checks: list[tuple[str, bool, str]],
) -> None:
    connection.execute(
        """
        delete from narratives.narrative_validation
        where station_id = ? and obs_date = ? and model = ? and prompt_version = ?
        """,
        [station_id, obs_date, model, prompt_version],
    )
    checked_at = datetime.now()
    connection.executemany(
        """
        insert into narratives.narrative_validation values (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (station_id, obs_date, model, prompt_version, name, passed, detail, checked_at)
            for name, passed, detail in checks
        ],
    )


def mart_record(
    connection: duckdb.DuckDBPyConnection, station_id: str, obs_date: date
) -> dict[str, object] | None:
    cursor = connection.execute(
        "select * from marts.mart_daily_weather where station_id = ? and obs_date = ?",
        [station_id, obs_date],
    )
    row = cursor.fetchone()
    if row is None:
        return None
    columns = [description[0] for description in cursor.description]
    return dict(zip(columns, row, strict=True))
