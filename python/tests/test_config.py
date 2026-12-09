import textwrap
from datetime import date
from pathlib import Path

import pytest

from weather_platform.config import ConfigError, load_config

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


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "pipeline.yml"
    path.write_text(text)
    return path


def test_loads_source_settings(tmp_path):
    config = load_config(write(tmp_path, VALID))

    assert config.source.base_url == "https://www.ncei.noaa.gov/pub/data/ghcn/daily"
    assert config.source.reference_files == ("ghcnd-stations.txt", "readme.txt")
    assert config.source.timeout_seconds == 12.0
    assert config.source.attempts == 4
    assert config.source.backoff_seconds == 0.2


def test_loads_window_and_targets(tmp_path):
    config = load_config(write(tmp_path, VALID))

    assert config.window.start == date(2025, 1, 1)
    assert config.window.end == date(2026, 12, 6)
    assert [target.station_id for target in config.targets] == [
        "CA006158731",
        "CA007025251",
    ]
    assert config.targets[0].city == "Toronto"
    assert config.targets[0].name == "Toronto Pearson Intl A"
    assert config.landing.root == Path("/tmp/landing")


def test_station_url_uses_legacy_file_name(tmp_path):
    config = load_config(write(tmp_path, VALID))

    assert (
        config.source.station_url("CA006158731")
        == "https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_station/CAN06158731.csv.gz"
    )
    assert (
        config.source.station_url("CAN07025251")
        == "https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_station/CAN07025251.csv.gz"
    )


def test_station_path_can_use_normalized_placeholder(tmp_path):
    text = VALID.replace("by_station/{station_id_legacy}.csv.gz", "by_station/{station_id}.csv.gz")
    config = load_config(write(tmp_path, text))

    assert config.source.station_url("CAN06158731").endswith("/by_station/CA006158731.csv.gz")


def test_reference_url(tmp_path):
    config = load_config(write(tmp_path, VALID))

    assert (
        config.source.reference_url("ghcnd-stations.txt")
        == "https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-stations.txt"
    )


def test_landing_root_defaults(tmp_path):
    text = VALID.replace("landing:\n  root: /tmp/landing\n", "")
    config = load_config(write(tmp_path, text))

    assert config.landing.root == Path("/data/landing")


def test_missing_targets_is_rejected(tmp_path):
    text = VALID.split("targets:")[0]
    with pytest.raises(ConfigError, match="targets"):
        load_config(write(tmp_path, text))


def test_empty_targets_is_rejected(tmp_path):
    text = VALID.split("targets:")[0] + "targets: []\n"
    with pytest.raises(ConfigError, match="targets"):
        load_config(write(tmp_path, text))


def test_duplicate_targets_are_rejected(tmp_path):
    text = VALID + "  - station_id: CAN06158731\n"
    with pytest.raises(ConfigError, match="duplicate"):
        load_config(write(tmp_path, text))


def test_window_must_be_ordered(tmp_path):
    text = VALID.replace("end: 2026-12-06", "end: 2024-01-01")
    with pytest.raises(ConfigError, match="window"):
        load_config(write(tmp_path, text))


def test_window_dates_must_parse(tmp_path):
    text = VALID.replace("start: 2025-01-01", 'start: "2025-13-01"')
    with pytest.raises(ConfigError, match="window"):
        load_config(write(tmp_path, text))


def test_base_url_must_be_http(tmp_path):
    text = VALID.replace("https://www.ncei.noaa.gov", "ftp://www.ncei.noaa.gov")
    with pytest.raises(ConfigError, match="base_url"):
        load_config(write(tmp_path, text))


def test_station_path_needs_a_placeholder(tmp_path):
    text = VALID.replace("by_station/{station_id_legacy}.csv.gz", "by_station/fixed.csv.gz")
    with pytest.raises(ConfigError, match="station_path"):
        load_config(write(tmp_path, text))


def test_missing_file_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "missing.yml")


def test_invalid_yaml_is_rejected(tmp_path):
    with pytest.raises(ConfigError):
        load_config(write(tmp_path, ":\n  - broken\n"))


def test_unknown_keys_are_ignored(tmp_path):
    text = VALID + "\nelements: []\n"
    config = load_config(write(tmp_path, text))

    assert len(config.targets) == 2


def test_the_shipped_config_loads():
    path = Path(__file__).resolve().parents[2] / "config" / "pipeline.yml"

    config = load_config(path)

    assert len(config.targets) == 5
    assert len(config.source.reference_files) == 4
    assert config.source.station_url("CA006158731").endswith("/by_station/CAN06158731.csv.gz")
