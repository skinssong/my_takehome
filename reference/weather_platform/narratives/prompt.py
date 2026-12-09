"""Prompt construction and the structured-output schema for narratives."""

from __future__ import annotations

from pydantic import BaseModel, Field

from .store import StationDay

PROMPT_VERSION = "v1"

SYSTEM_INSTRUCTION = (
    "You are a concise weather writer for a Canadian city desk. You write "
    "short, plain, factual daily summaries from a fixed set of measurements. "
    "You never introduce numbers that were not given to you."
)


class NarrativeFact(BaseModel):
    element: str = Field(description="GHCN element code exactly as supplied, e.g. TMAX")
    value: float = Field(description="The numeric value cited, in the supplied unit")
    unit: str = Field(description="The unit exactly as supplied, e.g. °C or mm")


class NarrativePayload(BaseModel):
    narrative: str = Field(description="Two to four sentences of plain prose")
    facts: list[NarrativeFact] = Field(
        description="Every measurement cited in the narrative"
    )


def format_value(value: float, unit: str) -> str:
    if unit == "deg":
        return f"{value:.0f} {unit}"
    return f"{value:.1f} {unit}"


def build_prompt(day: StationDay) -> str:
    measurements = "\n".join(
        f"- {element}: {format_value(value, unit)}"
        for element, value, unit in day.measurements
    )
    return f"""Station: {day.station_name}
City: {day.metro}
Province: {day.province}
Country: Canada
Date: {day.obs_date.isoformat()}

Measurements for this day:
{measurements}

Write 2 to 4 sentences of plain prose summarising this day's weather for a
general reader.

Rules:
- Use only the measurements listed above.
- Do not mention any weather element that is not listed.
- Mention the city and the date in the narrative.
- In the facts array, list every measurement you cite, using the element code,
  the numeric value, and the unit exactly as supplied above.
- Do not add forecasts, historical comparisons, records, or advice.
"""
