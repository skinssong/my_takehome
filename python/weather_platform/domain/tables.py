"""The warehouse tables.

Record tables derive their columns and types from the parser dataclasses in
``ghcnd``, so every field is declared once. The operational tables have no
record behind them and declare their columns here. The DDL, insert, and
upsert statements are generated from either kind of definition.
"""

from collections.abc import Mapping
from dataclasses import dataclass, fields
from datetime import date
from typing import Any, Self, get_type_hints

from weather_platform.domain.ghcnd import Country, InventoryEntry, Observation, Station


@dataclass(frozen=True)
class Column:
    name: str
    type: str


DUCKDB_TYPES = {str: "VARCHAR", int: "INTEGER", float: "DOUBLE", date: "DATE"}
PROVENANCE = (
    Column("file_sha256", "VARCHAR"),
    Column("ingested_at", "TIMESTAMP"),
)


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[Column, ...]
    key: tuple[str, ...] = ()

    @classmethod
    def from_record(
        cls,
        name: str,
        record: type[Any],
        extra: tuple[Column, ...] = (),
        key: tuple[str, ...] = (),
    ) -> Self:
        hints = get_type_hints(record)
        columns = []
        for field in fields(record):
            try:
                columns.append(Column(field.name, DUCKDB_TYPES[hints[field.name]]))
            except KeyError:
                raise TypeError(
                    f"{record.__name__}.{field.name} has no DuckDB type for {hints[field.name]!r}"
                ) from None
        return cls(name, tuple(columns) + extra, key)

    @property
    def ddl(self) -> str:
        lines = [f"{column.name} {column.type}" for column in self.columns]
        if self.key:
            lines.append(f"PRIMARY KEY ({', '.join(self.key)})")
        body = ",\n  ".join(lines)
        return f"CREATE TABLE IF NOT EXISTS {self.name} (\n  {body}\n)"

    @property
    def insert(self) -> str:
        columns = ", ".join(column.name for column in self.columns)
        marks = ", ".join("?" for _ in self.columns)
        return f"INSERT INTO {self.name} ({columns}) VALUES ({marks})"

    @property
    def upsert(self) -> str:
        if not self.key:
            raise ValueError(f"{self.name} has no key to upsert on")
        updates = ", ".join(
            f"{column.name} = excluded.{column.name}"
            for column in self.columns
            if column.name not in self.key
        )
        return f"{self.insert} ON CONFLICT ({', '.join(self.key)}) DO UPDATE SET {updates}"

    def row(self, values: Mapping[str, Any]) -> tuple[Any, ...]:
        return tuple(values[column.name] for column in self.columns)


OBSERVATIONS = Table.from_record("raw.observations", Observation, extra=PROVENANCE)
STATIONS = Table.from_record("raw.stations", Station, extra=PROVENANCE)
INVENTORY = Table.from_record("raw.inventory", InventoryEntry, extra=PROVENANCE)
COUNTRIES = Table.from_record("raw.countries", Country, extra=PROVENANCE)

WATERMARK = Table(
    "raw.station_watermark",
    (
        Column("station_id", "VARCHAR"),
        Column("max_date", "DATE"),
        Column("file_sha256", "VARCHAR"),
        Column("updated_at", "TIMESTAMP"),
    ),
    key=("station_id",),
)

LEDGER = Table(
    "raw.ingest_ledger",
    (
        Column("logical_name", "VARCHAR"),
        Column("sha256", "VARCHAR"),
        Column("parser_version", "INTEGER"),
        Column("rows_loaded", "BIGINT"),
        Column("issues", "INTEGER"),
        Column("run_id", "VARCHAR"),
        Column("ingested_at", "TIMESTAMP"),
    ),
    key=("logical_name", "sha256", "parser_version"),
)

ISSUES = Table(
    "quality.issues",
    (
        Column("logical_name", "VARCHAR"),
        Column("sha256", "VARCHAR"),
        Column("line_number", "BIGINT"),
        Column("rule", "VARCHAR"),
        Column("detail", "VARCHAR"),
        Column("ingested_at", "TIMESTAMP"),
    ),
)

# Application-owned tables. The narrate stage writes rows; dbt only reads them.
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

ALL_TABLES = (OBSERVATIONS, STATIONS, INVENTORY, COUNTRIES, WATERMARK, LEDGER, ISSUES)
APP_TABLES = (NARRATIVES,)
