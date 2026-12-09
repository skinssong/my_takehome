from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from .station_ids import legacy_station_id, normalize_station_id


class ConfigError(Exception):
    """Raised when pipeline configuration is missing or invalid."""


@dataclass(frozen=True)
class Source:
    base_url: str
    station_path: str
    reference_files: tuple[str, ...]
    timeout_seconds: float = 30.0
    attempts: int = 3
    backoff_seconds: float = 0.5

    def station_url(self, station_id: str) -> str:
        path = self.station_path.format(
            station_id=normalize_station_id(station_id),
            station_id_legacy=legacy_station_id(station_id),
        )
        return _join_url(self.base_url, path)

    def reference_url(self, name: str) -> str:
        return _join_url(self.base_url, name)


@dataclass(frozen=True)
class Window:
    start: date
    end: date


@dataclass(frozen=True)
class Landing:
    root: Path


@dataclass(frozen=True)
class Target:
    station_id: str
    city: str = ""
    name: str = ""


@dataclass(frozen=True)
class PipelineConfig:
    source: Source
    window: Window
    targets: tuple[Target, ...]
    landing: Landing


def _join_url(base: str, path: str) -> str:
    return f"{base.rstrip('/')}/{path.lstrip('/')}"


def _source(raw: dict[str, Any]) -> Source:
    base_url = raw["base_url"]
    station_path = raw["station_path"]
    if not base_url.startswith(("http://", "https://")):
        raise ConfigError(f"source.base_url must be http(s), got {base_url!r}")
    if "{station_id" not in station_path:
        raise ConfigError("source.station_path must contain {station_id} or {station_id_legacy}")
    return Source(
        base_url=base_url,
        station_path=station_path,
        reference_files=tuple(raw["reference_files"]),
        timeout_seconds=float(raw.get("timeout_seconds", 30)),
        attempts=int(raw.get("attempts", 3)),
        backoff_seconds=float(raw.get("backoff_seconds", 0.5)),
    )


def _window(raw: dict[str, Any]) -> Window:
    try:
        window = Window(
            start=date.fromisoformat(str(raw["start"])),
            end=date.fromisoformat(str(raw["end"])),
        )
    except (KeyError, ValueError) as exc:
        raise ConfigError(f"window: {exc}") from exc
    if window.start > window.end:
        raise ConfigError(f"window start {window.start} is after end {window.end}")
    return window


def _targets(raw: list[dict[str, Any]]) -> tuple[Target, ...]:
    if not raw:
        raise ConfigError("targets must be a non-empty list")
    targets = tuple(
        Target(
            station_id=normalize_station_id(item["station_id"]),
            city=item.get("city", ""),
            name=item.get("name", ""),
        )
        for item in raw
    )
    ids = [target.station_id for target in targets]
    if len(ids) != len(set(ids)):
        raise ConfigError("duplicate station_id in targets")
    return targets


def load_config(path: str | Path) -> PipelineConfig:
    path = Path(path)
    try:
        raw = yaml.safe_load(path.read_text())
        return PipelineConfig(
            source=_source(raw["source"]),
            window=_window(raw["window"]),
            targets=_targets(raw["targets"]),
            landing=Landing(Path((raw.get("landing") or {}).get("root", "/data/landing"))),
        )
    except FileNotFoundError as exc:
        raise ConfigError(f"config file not found: {path}") from exc
    except (yaml.YAMLError, ValueError, KeyError, TypeError) as exc:
        raise ConfigError(f"invalid config: {exc}") from exc
