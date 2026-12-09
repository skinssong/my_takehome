"""Typed, read-only view of config/pipeline.yml.

Every selection decision in the pipeline (which stations, which elements, which
units, which window) comes from this module. dbt reads the same values from the
`raw.raw_config` and `raw.raw_element_units` tables that ingestion writes, so
there is a single source of truth.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date
from functools import lru_cache
from pathlib import Path

import yaml

from .station_ids import legacy_station_id

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = REPO_ROOT / "config" / "pipeline.yml"
DEFAULT_DB_PATH = REPO_ROOT / "data" / "warehouse" / "weather.duckdb"

METADATA_FILES = (
    "ghcnd-stations.txt",
    "ghcnd-inventory.txt",
    "ghcnd-countries.txt",
    "readme.txt",
)


@dataclass(frozen=True)
class SourceEndpoint:
    name: str
    base_url: str
    station_path: str
    metadata_path: str
    timeout_seconds: int

    def station_url(self, station_id: str) -> str:
        path = self.station_path.format(
            station_id=station_id, station_id_legacy=legacy_station_id(station_id)
        )
        return f"{self.base_url.rstrip('/')}/{path}"

    def metadata_url(self, name: str) -> str:
        return f"{self.base_url.rstrip('/')}/{self.metadata_path.format(name=name)}"


@dataclass(frozen=True)
class Target:
    metro: str
    station_id: str


@dataclass(frozen=True)
class ElementUnit:
    element: str
    column: str
    divisor: float
    unit: str

    def scale(self, value: float) -> float:
        """Convert a raw GHCN value to the configured unit."""
        return value / self.divisor


@dataclass(frozen=True)
class NarrativeConfig:
    model: str
    start: date
    end: date
    prompt_version: str
    rpm: int
    max_retries: int
    timeout_seconds: int
    temperature: float


@dataclass(frozen=True)
class PipelineConfig:
    path: Path
    endpoints: tuple[SourceEndpoint, ...]
    window_start: date
    window_end: date
    targets: tuple[Target, ...]
    element_allowlist: tuple[str, ...]
    element_units: dict[str, ElementUnit]
    missing_value_threshold: int
    narratives: NarrativeConfig
    duckdb_path: Path

    @property
    def station_ids(self) -> tuple[str, ...]:
        return tuple(t.station_id for t in self.targets)

    @property
    def raw_dir(self) -> Path:
        return REPO_ROOT / "data" / "raw"

    @property
    def station_dir(self) -> Path:
        return self.raw_dir / "by_station"

    @property
    def metadata_dir(self) -> Path:
        return self.raw_dir / "metadata"

    def config_rows(self) -> list[tuple[str, str]]:
        """Flat key/value rows written to raw.raw_config for dbt."""
        return [
            ("window_start", self.window_start.isoformat()),
            ("window_end", self.window_end.isoformat()),
            ("missing_value_threshold", str(self.missing_value_threshold)),
            ("narratives_start", self.narratives.start.isoformat()),
            ("narratives_end", self.narratives.end.isoformat()),
            ("narrative_model", self.narratives.model),
            ("prompt_version", self.narratives.prompt_version),
        ]


def _as_date(value: object, field: str) -> date:
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value))
    except ValueError as exc:  # pragma: no cover - config error path
        raise ValueError(f"{field} must be an ISO date, got {value!r}") from exc


def load_config(path: Path | str | None = None) -> PipelineConfig:
    config_path = Path(path) if path else DEFAULT_CONFIG_PATH
    with config_path.open(encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}

    endpoints = tuple(
        SourceEndpoint(
            name=item["name"],
            base_url=item["base_url"],
            station_path=item["station_path"],
            metadata_path=item["metadata_path"],
            timeout_seconds=int(item.get("timeout_seconds", 20)),
        )
        for item in raw["sources"]["endpoints"]
    )
    if not endpoints:
        raise ValueError("config must declare at least one source endpoint")

    targets = tuple(
        Target(metro=item["metro"], station_id=item["station_id"])
        for item in raw["targets"]
    )
    if not targets:
        raise ValueError("config must declare at least one target")
    if len({t.station_id for t in targets}) != len(targets):
        raise ValueError("target station_id values must be unique")

    element_units = {
        element: ElementUnit(
            element=element,
            column=spec["column"],
            divisor=float(spec["divisor"]),
            unit=spec["unit"],
        )
        for element, spec in raw["elements"]["units"].items()
    }

    narrative_raw = raw["narratives"]
    narratives = NarrativeConfig(
        model=narrative_raw["model"],
        start=_as_date(narrative_raw["start"], "narratives.start"),
        end=_as_date(narrative_raw["end"], "narratives.end"),
        prompt_version=str(narrative_raw["prompt_version"]),
        rpm=int(narrative_raw.get("rpm", 8)),
        max_retries=int(narrative_raw.get("max_retries", 4)),
        timeout_seconds=int(narrative_raw.get("timeout_seconds", 60)),
        temperature=float(narrative_raw.get("temperature", 0.2)),
    )

    window = raw["window"]
    duckdb_path = Path(os.environ.get("WEATHER_DUCKDB_PATH", DEFAULT_DB_PATH))

    return PipelineConfig(
        path=config_path,
        endpoints=endpoints,
        window_start=_as_date(window["start"], "window.start"),
        window_end=_as_date(window["end"], "window.end"),
        targets=targets,
        element_allowlist=tuple(raw["elements"].get("allowlist") or ()),
        element_units=element_units,
        missing_value_threshold=int(raw.get("missing_value_threshold", -9999)),
        narratives=narratives,
        duckdb_path=duckdb_path,
    )


@lru_cache(maxsize=1)
def get_config() -> PipelineConfig:
    return load_config()
