"""Fixed-width parsing and station id normalisation."""

from __future__ import annotations

import pytest

from weather_platform.ingest import (
    normalize_station_id,
    parse_inventory_line,
    parse_observation_row,
    parse_station_line,
)
from weather_platform.station_ids import legacy_station_id

STATION_LINE = (
    "CAN01108395  49.1947 -123.1839    4.3 BC VANCOUVER INTL A                       71892"
)
INVENTORY_LINE = "CAN06158731  43.6767  -79.6306 TMAX 2013 2026"


def test_parse_station_line_reads_every_fixed_width_field():
    record = parse_station_line(STATION_LINE)
    assert record is not None
    assert record["station_id"] == "CAN01108395"
    assert record["normalized_station_id"] == "CA001108395"
    assert record["latitude"] == pytest.approx(49.1947)
    assert record["longitude"] == pytest.approx(-123.1839)
    assert record["elevation_m"] == pytest.approx(4.3)
    assert record["province"] == "BC"
    assert record["name"] == "VANCOUVER INTL A"
    assert record["wmo_id"] == "71892"


def test_parse_station_line_keeps_negative_longitude_sign():
    line = (
        "CAN06158731  43.6767  -79.6306  173.4 "
        "ON TORONTO INTL A                       71624"
    )
    record = parse_station_line(line)
    assert record is not None
    assert record["longitude"] == pytest.approx(-79.6306)
    assert record["province"] == "ON"


def test_parse_inventory_line_splits_element_and_years():
    record = parse_inventory_line(INVENTORY_LINE)
    assert record is not None
    assert record["station_id"] == "CAN06158731"
    assert record["normalized_station_id"] == "CA006158731"
    assert record["element"] == "TMAX"
    assert record["first_year"] == 2013
    assert record["last_year"] == 2026


@pytest.mark.parametrize(
    ("legacy", "expected"),
    [
        ("CAN06158731", "CA006158731"),
        ("CAN07025251", "CA007025251"),
        ("CAN01108395", "CA001108395"),
        ("CAN03031092", "CA003031092"),
        ("CAN06106001", "CA006106001"),
    ],
)
def test_normalize_station_id_maps_legacy_can_ids(legacy, expected):
    assert normalize_station_id(legacy) == expected


def test_normalize_station_id_passes_through_modern_ids():
    assert normalize_station_id("CA006158731") == "CA006158731"
    assert normalize_station_id("USW00094728") == "USW00094728"
    assert normalize_station_id("  CA006158731  ") == "CA006158731"


def test_parse_station_line_handles_short_and_blank_lines():
    assert parse_station_line("") is None
    assert parse_station_line("   ") is None
    record = parse_station_line("USW00094728")
    assert record is not None
    assert record["name"] is None


@pytest.mark.parametrize(
    ("modern", "expected"),
    [
        ("CA006158731", "CAN06158731"),
        ("CA007025251", "CAN07025251"),
        ("CA001108395", "CAN01108395"),
        ("CA003031092", "CAN03031092"),
        ("CA006106001", "CAN06106001"),
    ],
)
def test_legacy_station_id_maps_modern_ids_back(modern, expected):
    assert legacy_station_id(modern) == expected


def test_legacy_station_id_strips_and_passes_through_other_forms():
    assert legacy_station_id("  CAN06158731  ") == "CAN06158731"
    assert legacy_station_id("USW00094728") == "USW00094728"


def test_parse_observation_row_normalises_legacy_station_ids():
    row = ["CAN06158731", "20261206", "TMAX", "12", "", "", "C", ""]
    parsed = parse_observation_row(row)
    assert parsed is not None
    assert parsed[0] == "CA006158731"
    assert parsed[1] == "20261206"
    assert parsed[3] == 12


def test_parse_observation_row_keeps_modern_station_ids():
    row = ["CA006158731", "20261206", "TMAX", "12", "", "", "C", ""]
    parsed = parse_observation_row(row)
    assert parsed is not None
    assert parsed[0] == "CA006158731"
