"""Narrative domain: requests, results, prompts, and validation rules."""

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Self

NUMBER = re.compile(r"(?<![\d-])-?\d+(?:\.\d+)?")
MAX_WORDS = 120
VALUE_TOLERANCE = 0.5


class NarrativeError(RuntimeError):
    pass


@dataclass(frozen=True)
class Reading:
    value: float
    unit: str
    flagged: bool


@dataclass(frozen=True)
class Request:
    station_id: str
    observation_date: date
    city: str
    station_name: str
    context_json: str
    observations: Mapping[str, Reading]
    reason: str
    attempts: int

    def context(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "city": self.city,
            "station_name": self.station_name,
            "date": self.observation_date.isoformat(),
            "observations": {
                element: {
                    "value": reading.value,
                    "unit": reading.unit,
                    "flagged": reading.flagged,
                }
                for element, reading in sorted(self.observations.items())
            },
        }

    @classmethod
    def from_row(cls, row: tuple[Any, ...], cities: Mapping[str, str]) -> Self:
        station_id, observation_date, station_name, context_json, reason, attempts = row
        context = json.loads(context_json)
        station_name = station_name or str(context.get("station_name") or station_id)
        return cls(
            station_id=station_id,
            observation_date=observation_date,
            city=cities.get(station_id) or station_name,
            station_name=station_name,
            context_json=context_json,
            observations={
                element: Reading(
                    round(float(item["value"]), 1),
                    str(item["unit"]),
                    bool(item["flagged"]),
                )
                for element, item in context["observations"].items()
            },
            reason=reason,
            attempts=int(attempts),
        )


@dataclass(frozen=True)
class Validation:
    passed: bool
    issues: tuple[str, ...]
    validator: str


@dataclass(frozen=True)
class NarrativeResult:
    request: Request
    narrative: str
    validation: Validation
    model: str
    prompt_version: int
    generated_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.request.station_id,
            "observation_date": self.request.observation_date.isoformat(),
            "city": self.request.city,
            "station_name": self.request.station_name,
            "narrative": self.narrative,
            "model": self.model,
            "prompt_version": self.prompt_version,
            "generated_at": self.generated_at.isoformat(),
            "validation": {
                "passed": self.validation.passed,
                "issues": list(self.validation.issues),
                "validator": self.validation.validator,
            },
            "input": self.request.context(),
        }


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


def _context(request: Request) -> str:
    return json.dumps(request.context(), indent=2, sort_keys=True)


def build_prompt(request: Request) -> str:
    return (
        "You write concise daily weather narratives for Canadian airports.\n"
        "Use only the observations in the JSON below. Do not invent values, "
        "elements, dates, or conditions.\n"
        "Write 2 to 4 sentences of plain prose, with no title, heading, or bullets.\n"
        "Include the high and low temperature and precipitation when they are available.\n"
        "Use the units shown in the JSON. If an observation is flagged, say it is provisional.\n"
        "\n"
        f"Station: {request.city} ({request.station_name})\n"
        f"Date: {request.observation_date.isoformat()}\n"
        f"Observations:\n{_context(request)}\n"
        "\n"
        "Return only the narrative."
    )


def build_validation_prompt(request: Request, narrative: str) -> str:
    return (
        "You are a strict fact-checker for weather narratives.\n"
        "Compare the narrative with the observations JSON. Flag any number, element, "
        "date, or weather claim that the observations do not support, and flag a missing "
        "high, low, or precipitation when those observations exist.\n"
        'Return JSON with exactly this shape: {"grounded": true, "issues": []}.\n'
        "\n"
        f"Narrative:\n{narrative}\n"
        "\n"
        f"Observations:\n{_context(request)}"
    )


def validate_narrative(request: Request, narrative: str) -> Validation:
    issues: list[str] = []
    text = narrative.strip()
    if not text:
        issues.append("narrative is empty")
    if len(text.split()) > MAX_WORDS:
        issues.append(f"narrative exceeds {MAX_WORDS} words")

    day = request.observation_date
    allowed = [reading.value for reading in request.observations.values()]
    allowed.extend([float(day.year), float(day.month), float(day.day)])
    normalized = text.replace("−", "-")
    for token in NUMBER.findall(normalized):
        value = float(token)
        if not any(abs(value - candidate) <= VALUE_TOLERANCE for candidate in allowed):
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
