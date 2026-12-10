import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from weather_platform.config import Narrative, Validator
from weather_platform.narrative import (
    build_prompt,
    ensure_schema,
    generate_narratives,
    read_requests,
    supersede,
    validate_narrative,
)

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
DAY = date(2026, 12, 6)

TORONTO = "CA006158731"
MONTREAL = "CA007025251"
CITIES = {TORONTO: "Toronto", MONTREAL: "Montreal"}

TORONTO_OBSERVATIONS = {
    "TMAX": {"value": 3.2, "unit": "°C", "flagged": False},
    "TMIN": {"value": -1.0, "unit": "°C", "flagged": False},
    "PRCP": {"value": 0.0, "unit": "mm", "flagged": False},
}
MONTREAL_OBSERVATIONS = {
    "TMAX": {"value": 1.0, "unit": "°C", "flagged": False},
    "TMIN": {"value": -5.0, "unit": "°C", "flagged": False},
    "PRCP": {"value": 2.4, "unit": "mm", "flagged": False},
}
NARRATIVES = {
    TORONTO: "Toronto had a high of 3.2 °C and a low of -1.0 °C, with 0.0 mm of precipitation.",
    MONTREAL: "Montreal reached 1.0 °C and fell to -5.0 °C, with 2.4 mm of precipitation.",
}


def context_json(station_id: str, station_name: str, observations: dict) -> str:
    return json.dumps(
        {
            "station_id": station_id,
            "station_name": station_name,
            "date": DAY.isoformat(),
            "observations": observations,
        }
    )


def make_conn(tmp_path: Path) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(str(tmp_path / "weather.duckdb"))
    conn.execute("create schema main_marts")
    conn.execute(
        """
        create table main_marts.ops_narrative_requests (
            station_id varchar,
            observation_date date,
            station_name varchar,
            context_json varchar,
            reason varchar,
            attempts integer
        )
        """
    )
    conn.execute(
        "insert into main_marts.ops_narrative_requests values (?, ?, ?, ?, ?, ?)",
        [
            TORONTO,
            DAY,
            "TORONTO INTL A",
            context_json(TORONTO, "TORONTO INTL A", TORONTO_OBSERVATIONS),
            "missing",
            0,
        ],
    )
    conn.execute(
        "insert into main_marts.ops_narrative_requests values (?, ?, ?, ?, ?, ?)",
        [
            MONTREAL,
            DAY,
            "MONTREAL INTL A",
            context_json(MONTREAL, "MONTREAL INTL A", MONTREAL_OBSERVATIONS),
            "missing",
            0,
        ],
    )
    return conn


class FakeGenerator:
    def __init__(
        self,
        narratives: dict[str, str],
        validation: str = '{"grounded": true, "issues": []}',
    ) -> None:
        self.narratives = narratives
        self.validation = validation
        self.calls: list[tuple[str, str, float, bool]] = []

    def generate(
        self, prompt: str, *, model: str, temperature: float, json_mode: bool = False
    ) -> str:
        self.calls.append((prompt, model, temperature, json_mode))
        if json_mode:
            return self.validation
        for station_id, narrative in self.narratives.items():
            if station_id in prompt:
                return narrative
        raise AssertionError("prompt did not contain a known station id")


def narrative_config(tmp_path: Path, *, llm: bool = False) -> Narrative:
    return Narrative(
        model="fake-model",
        prompt_version=1,
        max_rows=10,
        requests_per_minute=6000,
        temperature=0.0,
        output_root=tmp_path,
        validator=Validator(enabled=True, llm=llm, model="fake-validator"),
    )


def test_requests_feed_prompt_and_deterministic_validation(tmp_path):
    conn = make_conn(tmp_path)
    requests = read_requests(conn, narrative_config(tmp_path), CITIES)

    assert [request.station_id for request in requests] == [TORONTO, MONTREAL]
    assert requests[0].reason == "missing"
    assert requests[0].city == "Toronto"

    station_day = requests[0].station_day()
    prompt = build_prompt(station_day)
    assert "Toronto" in prompt
    assert "3.2" in prompt
    assert validate_narrative(station_day, "On 2026-12-06, " + NARRATIVES[TORONTO]).passed

    result = validate_narrative(station_day, "The high was 9.9 °C.")
    assert not result.passed
    assert any("9.9" in issue for issue in result.issues)


def test_generation_persists_outcomes_jsonl_and_stores_context_verbatim(tmp_path):
    conn = make_conn(tmp_path)
    generator = FakeGenerator(NARRATIVES)

    run = generate_narratives(
        conn,
        narrative_config(tmp_path),
        CITIES,
        generator,
        output_dir=tmp_path / "narratives",
        now=NOW,
        sleep=lambda _: None,
    )

    assert len(run.results) == 2
    assert run.failures == ()
    assert all(result.validation.passed for result in run.results)
    assert conn.execute("select count(*) from narrative.daily_narrative").fetchone() == (2,)
    stored = conn.execute(
        "select station_id, input_json, attempts, validation_status "
        "from narrative.daily_narrative order by station_id"
    ).fetchall()
    assert stored[0][1] == context_json(TORONTO, "TORONTO INTL A", TORONTO_OBSERVATIONS)
    assert (stored[0][2], stored[0][3]) == (1, "passed")
    assert run.output_path is not None
    assert len(run.output_path.read_text().strip().splitlines()) == 2
    assert len(generator.calls) == 2

    conn.execute("delete from main_marts.ops_narrative_requests")
    again = generate_narratives(
        conn,
        narrative_config(tmp_path),
        CITIES,
        generator,
        output_dir=tmp_path / "narratives",
        now=NOW,
        sleep=lambda _: None,
    )

    assert again.results == ()
    assert len(generator.calls) == 2
    assert conn.execute("select count(*) from narrative.daily_narrative").fetchone() == (2,)


def test_llm_validation_can_fail_a_narrative(tmp_path):
    conn = make_conn(tmp_path)
    conn.execute("update main_marts.ops_narrative_requests set attempts = 2")
    generator = FakeGenerator(
        NARRATIVES,
        '{"grounded": false, "issues": ["high temperature not supported"]}',
    )

    run = generate_narratives(
        conn,
        narrative_config(tmp_path, llm=True),
        CITIES,
        generator,
        limit=1,
        output_dir=tmp_path / "narratives",
        now=NOW,
        sleep=lambda _: None,
    )

    assert len(run.results) == 1
    result = run.results[0]
    assert not result.validation.passed
    assert result.validation.validator == "deterministic+fake-validator"
    assert "high temperature not supported" in result.validation.issues
    assert generator.calls[-1][3] is True

    status = conn.execute(
        "select validation_status, validator_model, attempts from narrative.daily_narrative"
    ).fetchone()
    assert status == ("failed", "deterministic+fake-validator", 3)


def test_supersede_marks_narratives_from_other_settings(tmp_path):
    conn = make_conn(tmp_path)
    ensure_schema(conn)
    conn.execute(
        """
        insert into narrative.daily_narrative
        values ('CA006158731', '2026-12-06', 'Toronto', 'TORONTO INTL A', 'old',
                'old-model', 1, '2026-12-06 12:00:00', '{}', 'passed', '[]', 'deterministic',
                '2026-12-06 12:00:00', 1)
        """
    )
    conn.execute(
        """
        insert into narrative.daily_narrative
        values ('CA007025251', '2026-12-06', 'Montreal', 'MONTREAL INTL A', 'current',
                'fake-model', 1, '2026-12-06 12:00:00', '{}', 'passed', '[]', 'deterministic',
                '2026-12-06 12:00:00', 1)
        """
    )

    assert supersede(conn, narrative_config(tmp_path)) == 1
    rows = conn.execute(
        "select station_id, validation_status from narrative.daily_narrative order by station_id"
    ).fetchall()
    assert rows == [(TORONTO, "superseded"), (MONTREAL, "passed")]
