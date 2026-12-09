"""Narrative validation: tolerance, date/place mention, and fact checks."""

from __future__ import annotations

import json
from datetime import date, datetime

from weather_platform.narratives.store import NarrativeRow
from weather_platform.narratives.validate import (
    count_sentences,
    fact_matches_mart,
    mentions_date,
    mentions_place,
    validate_row,
)

ELEMENT_COLUMNS = {
    "TMAX": "tmax_c",
    "TMIN": "tmin_c",
    "PRCP": "prcp_mm",
    "SNWD": "snowd_mm",
}
MART = {
    "station_name": "TORONTO INTL A",
    "tmax_c": 14.3,
    "tmin_c": -1.4,
    "prcp_mm": 0.0,
    "snowd_mm": None,
}


def _row(narrative: str, facts: list[dict]) -> NarrativeRow:
    return NarrativeRow(
        station_id="CA006158731",
        obs_date=date(2024, 4, 22),
        metro="Toronto",
        model="gemini-3.5-flash",
        prompt_version="v1",
        input_hash="x",
        narrative=narrative,
        facts_json=json.dumps(facts),
        status="ok",
        attempts=1,
        error=None,
        generated_at=datetime(2024, 5, 1),
    )


def test_fact_tolerance_is_one_tenth_in_the_scaled_unit():
    assert fact_matches_mart(14.3, 14.3)
    assert fact_matches_mart(14.39, 14.3)
    assert fact_matches_mart(14.21, 14.3)
    assert not fact_matches_mart(14.5, 14.3)
    assert not fact_matches_mart(0.0, None)


def test_date_mention_accepts_common_prose_forms():
    value = date(2024, 4, 22)
    assert mentions_date("On 2024-04-22 it rained.", value)
    assert mentions_date("On April 22, Toronto was mild.", value)
    assert mentions_date("Toronto on 22 April 2024 was mild.", value)
    assert mentions_date("Conditions on Apr 22 were mild.", value)
    assert not mentions_date("On April 23, Toronto was mild.", value)


def test_place_mention_accepts_metro_or_station_name():
    assert mentions_place("Toronto was mild.", "Toronto", "TORONTO INTL A")
    assert mentions_place("At Toronto Intl A it was mild.", "Toronto", "TORONTO INTL A")
    assert not mentions_place("Ottawa was mild.", "Toronto", "TORONTO INTL A")


def test_sentence_counting():
    assert count_sentences("One. Two.") == 2
    assert count_sentences("One. Two. Three. Four.") == 4
    assert count_sentences("No terminator") == 1


def test_validate_row_passes_a_correct_narrative():
    row = _row(
        "On April 22, Toronto reached 14.3 °C with a low of -1.4 °C. "
        "Precipitation was 0.0 mm.",
        [
            {"element": "TMAX", "value": 14.3, "unit": "°C"},
            {"element": "TMIN", "value": -1.4, "unit": "°C"},
            {"element": "PRCP", "value": 0.0, "unit": "mm"},
        ],
    )
    checks = dict((name, passed) for name, passed, _ in validate_row(row, MART, ELEMENT_COLUMNS))
    assert all(checks.values()), checks


def test_validate_row_catches_a_wrong_value_and_an_absent_element():
    row = _row(
        "On April 22, Toronto reached 19.9 °C. Snow depth was 12 mm.",
        [
            {"element": "TMAX", "value": 19.9, "unit": "°C"},
            {"element": "SNWD", "value": 12.0, "unit": "mm"},
        ],
    )
    checks = {name: (passed, detail) for name, passed, detail in validate_row(row, MART, ELEMENT_COLUMNS)}
    assert checks["facts_match_mart"][0] is False
    assert "TMAX" in checks["facts_match_mart"][1]
    assert checks["no_unobserved_element_cited"][0] is False
    assert "SNWD" in checks["no_unobserved_element_cited"][1]


def test_validate_row_catches_missing_place_and_date():
    row = _row(
        "It was mild with a high of 14.3 °C. Precipitation was 0.0 mm.",
        [{"element": "TMAX", "value": 14.3, "unit": "°C"}],
    )
    checks = {name: passed for name, passed, _ in validate_row(row, MART, ELEMENT_COLUMNS)}
    assert checks["station_or_metro_mentioned"] is False
    assert checks["date_mentioned"] is False
    assert checks["facts_match_mart"] is True
