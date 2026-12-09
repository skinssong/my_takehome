"""Header detection and observation row parsing, including synthetic CSV files."""

from __future__ import annotations

import gzip
from pathlib import Path

from weather_platform.ingest import (
    csv_has_header,
    parse_observation_row,
    read_station_observations,
)

HEADER = ["ID", "DATE", "ELEMENT", "DATA_VALUE", "M_FLAG", "Q_FLAG", "S_FLAG", "OBS_TIME"]
ROW = ["CA006158731", "20240422", "TMAX", "143", "", "", "C", ""]


def test_csv_has_header_detects_the_documented_header():
    assert csv_has_header(HEADER) is True
    assert csv_has_header(["id", "date"]) is True
    assert csv_has_header(ROW) is False
    assert csv_has_header([]) is False
    assert csv_has_header(None) is False


def test_parse_observation_row_types_the_value_and_blanks_flags():
    parsed = parse_observation_row(ROW)
    assert parsed == ("CA006158731", "20240422", "TMAX", 143, None, None, "C", None)


def test_parse_observation_row_keeps_a_missing_value_as_none():
    row = ["CA006158731", "20240422", "PRCP", "", "", "", "C", ""]
    parsed = parse_observation_row(row)
    assert parsed is not None
    assert parsed[3] is None


def test_parse_observation_row_rejects_rows_without_a_key():
    assert parse_observation_row([]) is None
    assert parse_observation_row(["", "20240422", "TMAX", "1"]) is None
    assert parse_observation_row(["CA006158731", "", "TMAX", "1"]) is None


def _write_gz(path: Path, lines: list[list[str]]) -> None:
    with gzip.open(path, "wt", encoding="utf-8", newline="") as handle:
        for line in lines:
            handle.write(",".join(line) + "\n")


def test_read_station_observations_skips_a_header_when_present(tmp_path):
    path = tmp_path / "with_header.csv.gz"
    _write_gz(path, [HEADER, ROW, ROW])
    has_header, rows = read_station_observations(path)
    assert has_header is True
    assert len(rows) == 2
    assert rows[0][:3] == ("CA006158731", "20240422", "TMAX")


def test_read_station_observations_keeps_every_row_when_headerless(tmp_path):
    path = tmp_path / "headerless.csv.gz"
    _write_gz(path, [ROW, ROW, ROW])
    has_header, rows = read_station_observations(path)
    assert has_header is False
    assert len(rows) == 3
