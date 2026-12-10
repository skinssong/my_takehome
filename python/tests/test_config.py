import textwrap
from datetime import date
from pathlib import Path

import pytest

from weather_platform.adapters.config import ConfigError, load_config
from weather_platform.domain.station_ids import legacy_station_id, normalize_station_id

VALID = textwrap.dedent(
    """\
    source:
      base_url: https://www.ncei.noaa.gov/pub/data/ghcn/daily
      station_path: by_station/{station_id_legacy}.csv.gz
      reference_files:
        - ghcnd-stations.txt
        - readme.txt
      timeout_seconds: 12
      attempts: 4
      backoff_seconds: 0.2
    window:
      start: 2025-01-01
      end: 2026-12-06
    landing:
      root: /tmp/landing
    targets:
      - station_id: CA006158731
        city: Toronto
        name: Toronto Pearson Intl A
      - station_id: CAN07025251
        city: Montreal
    """
)

NARRATIVE_BLOCK = textwrap.dedent(
    """\
    narrative:
      model: gemini-3.5-flash-lite
      prompt_version: 2
      max_rows: 9
      requests_per_minute: 20
      temperature: 0.1
      output_root: /tmp/outputs
      validator:
        enabled: true
        llm: true
        model: gemini-3.5-pro
    """
)

VALID = VALID.replace("targets:", NARRATIVE_BLOCK + "targets:", 1)


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "pipeline.yml"
    path.write_text(text)
    return path


def test_the_config_contract_and_its_errors(tmp_path):
    config = load_config(write(tmp_path, VALID))

    assert config.source.base_url == "https://www.ncei.noaa.gov/pub/data/ghcn/daily"
    assert config.source.reference_files == ("ghcnd-stations.txt", "readme.txt")
    assert config.source.timeout_seconds == 12.0
    assert config.source.attempts == 4
    assert config.source.backoff_seconds == 0.2
    assert (config.window.start, config.window.end) == (date(2025, 1, 1), date(2026, 12, 6))
    assert [target.station_id for target in config.targets] == ["CA006158731", "CA007025251"]
    assert config.targets[0].city == "Toronto"
    assert config.targets[0].name == "Toronto Pearson Intl A"
    assert config.landing_root == Path("/tmp/landing")
    assert config.narrative.model == "gemini-3.5-flash-lite"
    assert config.narrative.prompt_version == 2
    assert config.narrative.max_rows == 9
    assert config.narrative.requests_per_minute == 20
    assert config.narrative.temperature == 0.1
    assert config.narrative.output_root == Path("/tmp/outputs")
    assert config.narrative.validator.enabled is True
    assert config.narrative.validator.llm is True
    assert config.narrative.validator.model == "gemini-3.5-pro"
    assert config.source.station_url("CA006158731").endswith("/by_station/CAN06158731.csv.gz")
    assert config.source.station_url("CAN07025251").endswith("/by_station/CAN07025251.csv.gz")
    assert config.source.reference_url("ghcnd-stations.txt").endswith("/ghcnd-stations.txt")

    without_landing = VALID.replace("landing:\n  root: /tmp/landing\n", "")
    assert load_config(write(tmp_path, without_landing)).landing_root == Path("/data/landing")

    without_narrative = VALID.replace(NARRATIVE_BLOCK, "")
    defaults = load_config(write(tmp_path, without_narrative)).narrative
    assert defaults.model == "gemini-3.5-flash-lite"
    assert defaults.max_rows == 50
    assert defaults.validator.llm is False
    assert defaults.output_root == Path("/data/outputs")

    normalized_path = VALID.replace("{station_id_legacy}", "{station_id}")
    assert (
        load_config(write(tmp_path, normalized_path))
        .source.station_url("CAN06158731")
        .endswith("/by_station/CA006158731.csv.gz")
    )

    shipped = Path(__file__).resolve().parents[2] / "config" / "pipeline.yml"
    assert len(load_config(shipped).targets) == 5

    assert normalize_station_id("  CAN06158731  ") == "CA006158731"
    assert normalize_station_id("CA006158731") == "CA006158731"
    assert normalize_station_id("CANABC58731") == "CANABC58731"
    assert legacy_station_id("  CA006158731  ") == "CAN06158731"
    assert legacy_station_id("CA0ABCDEFGH") == "CA0ABCDEFGH"

    broken = [
        (VALID.split("targets:")[0], "targets"),
        (VALID.split("targets:")[0] + "targets: []\n", "targets"),
        (VALID + "  - station_id: CAN06158731\n", "duplicate"),
        (VALID.replace("end: 2026-12-06", "end: 2024-01-01"), "window"),
        (VALID.replace("start: 2025-01-01", 'start: "2025-13-01"'), "window"),
        (VALID.replace("start: 2025-01-01", "start: 2025-13-01"), "invalid config"),
        (
            VALID.replace("requests_per_minute: 20", "requests_per_minute: 0"),
            "requests_per_minute",
        ),
        (VALID.replace("temperature: 0.1", "temperature: 3"), "temperature"),
        (VALID.replace("https://www.ncei.noaa.gov", "ftp://www.ncei.noaa.gov"), "base_url"),
        (
            VALID.replace("by_station/{station_id_legacy}.csv.gz", "by_station/fixed.csv.gz"),
            "station_path",
        ),
    ]
    for text, match in broken:
        with pytest.raises(ConfigError, match=match):
            load_config(write(tmp_path, text))

    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "missing.yml")
    with pytest.raises(ConfigError):
        load_config(write(tmp_path, ":\n  - broken\n"))
