"""Typed views over config/pipeline.yml; each section validates itself."""

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Self

import yaml

from weather_platform.domain.station_ids import legacy_station_id, normalize_station_id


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

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Self:
        base_url = raw["base_url"]
        station_path = raw["station_path"]
        if not base_url.startswith(("http://", "https://")):
            raise ConfigError(f"source.base_url must be http(s), got {base_url!r}")
        if "{station_id" not in station_path:
            raise ConfigError(
                "source.station_path must contain {station_id} or {station_id_legacy}"
            )
        return cls(
            base_url=base_url,
            station_path=station_path,
            reference_files=tuple(raw["reference_files"]),
            timeout_seconds=float(raw.get("timeout_seconds", 30)),
            attempts=int(raw.get("attempts", 3)),
            backoff_seconds=float(raw.get("backoff_seconds", 0.5)),
        )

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

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Self:
        try:
            window = cls(
                start=date.fromisoformat(str(raw["start"])),
                end=date.fromisoformat(str(raw["end"])),
            )
        except (KeyError, ValueError) as exc:
            raise ConfigError(f"window: {exc}") from exc
        if window.start > window.end:
            raise ConfigError(f"window start {window.start} is after end {window.end}")
        return window


@dataclass(frozen=True)
class Target:
    station_id: str
    city: str = ""
    name: str = ""

    @classmethod
    def from_list(cls, raw: list[dict[str, Any]]) -> tuple[Self, ...]:
        if not raw:
            raise ConfigError("targets must be a non-empty list")
        targets = tuple(
            cls(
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


@dataclass(frozen=True)
class Validator:
    enabled: bool = True
    llm: bool = False
    model: str = "gemini-3.5-flash-lite"

    @classmethod
    def from_dict(cls, raw: dict[str, Any], *, model: str) -> Self:
        return cls(
            enabled=bool(raw.get("enabled", True)),
            llm=bool(raw.get("llm", False)),
            model=str(raw.get("model", model)),
        )


@dataclass(frozen=True)
class Narrative:
    model: str = "gemini-3.5-flash-lite"
    prompt_version: int = 1
    max_rows: int = 50
    requests_per_minute: int = 10
    temperature: float = 0.2
    output_root: Path = Path("/data/outputs")
    validator: Validator = field(default_factory=Validator)

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> Self:
        raw = raw or {}
        if not isinstance(raw, dict):
            raise ConfigError("narrative must be a mapping")
        validator_raw = raw.get("validator") or {}
        if not isinstance(validator_raw, dict):
            raise ConfigError("narrative.validator must be a mapping")
        model = str(raw.get("model", cls.model))
        try:
            narrative = cls(
                model=model,
                prompt_version=int(raw.get("prompt_version", 1)),
                max_rows=int(raw.get("max_rows", 50)),
                requests_per_minute=int(raw.get("requests_per_minute", 10)),
                temperature=float(raw.get("temperature", 0.2)),
                output_root=Path(str(raw.get("output_root", "/data/outputs"))),
                validator=Validator.from_dict(validator_raw, model=model),
            )
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"narrative: {exc}") from exc
        if not narrative.model:
            raise ConfigError("narrative.model must not be empty")
        if narrative.prompt_version < 1:
            raise ConfigError("narrative.prompt_version must be at least 1")
        if narrative.max_rows < 1:
            raise ConfigError("narrative.max_rows must be at least 1")
        if not 1 <= narrative.requests_per_minute <= 600:
            raise ConfigError("narrative.requests_per_minute must be between 1 and 600")
        if not 0 <= narrative.temperature <= 2:
            raise ConfigError("narrative.temperature must be between 0 and 2")
        return narrative


@dataclass(frozen=True)
class PipelineConfig:
    source: Source
    window: Window
    targets: tuple[Target, ...]
    landing_root: Path
    narrative: Narrative

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Self:
        return cls(
            source=Source.from_dict(raw["source"]),
            window=Window.from_dict(raw["window"]),
            targets=Target.from_list(raw["targets"]),
            landing_root=Path((raw.get("landing") or {}).get("root", "/data/landing")),
            narrative=Narrative.from_dict(raw.get("narrative")),
        )


def _join_url(base: str, path: str) -> str:
    return f"{base.rstrip('/')}/{path.lstrip('/')}"


def load_config(path: str | Path) -> PipelineConfig:
    path = Path(path)
    try:
        raw = yaml.safe_load(path.read_text())
        return PipelineConfig.from_dict(raw)
    except FileNotFoundError as exc:
        raise ConfigError(f"config file not found: {path}") from exc
    except (yaml.YAMLError, ValueError, KeyError, TypeError) as exc:
        raise ConfigError(f"invalid config: {exc}") from exc
