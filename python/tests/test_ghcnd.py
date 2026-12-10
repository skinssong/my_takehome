from datetime import date

import pytest

from weather_platform.domain.ghcnd import (
    COUNTRY_CODEC,
    INVENTORY_CODEC,
    STATION_CODEC,
    Country,
    InventoryEntry,
    Observation,
    Station,
    observation_codec,
    parse_countries,
    parse_inventory,
    parse_observations,
    parse_stations,
)

STATIONS_LINE = "ACW00011604  17.1167  -61.7833   10.1    ST JOHNS COOLIDGE FLD".ljust(85)
INVENTORY_LINE = "ACW00011604  17.1167  -61.7833 TMAX 1949 1949"


def test_parsing_keeps_good_rows_and_records_every_issue():
    lines = [
        "",
        "CAN06158731,20261201,TMAX,56,,,C,1200",
        "CAN06158731,2026,TMAX,56,,,C,",
        "CAN06158731,20261301,TMAX,56,,,C,",
        "CAN06158731,20261201,TMAX,hot,,,C,",
        "OTHER0000000,20261201,TMAX,56,,,C,",
        "CAN06158731,20261201,TMAX,56,,,C,",
        "CAN06158731,20261201,,56,,,C,",
        "too,few,fields",
    ]

    rows, issues = parse_observations(lines, "CA006158731")

    assert rows == [Observation("CA006158731", date(2026, 12, 1), "TMAX", 56, "", "", "C", "1200")]
    assert [(issue.line_number, issue.rule) for issue in issues] == [
        (3, "invalid_date"),
        (4, "invalid_date"),
        (5, "invalid_value"),
        (6, "station_mismatch"),
        (7, "duplicate"),
        (8, "invalid_element"),
        (9, "malformed_line"),
    ]
    assert issues[-1].detail == "expected 8 fields, got 3"

    stations, station_issues = parse_stations([STATIONS_LINE, "short"])
    assert station_issues[0].rule == "malformed_line"
    assert (stations[0].station_id, stations[0].latitude, stations[0].name) == (
        "ACW00011604",
        pytest.approx(17.1167),
        "ST JOHNS COOLIDGE FLD",
    )

    inventory, inventory_issues = parse_inventory([INVENTORY_LINE])
    assert inventory_issues == []
    assert inventory[0].element == "TMAX"

    countries, country_issues = parse_countries(["CA Canada", "US United States", "X"])
    assert [country.name for country in countries] == ["Canada", "United States"]
    assert country_issues[0].rule == "malformed_line"


def test_every_format_round_trips_through_its_codec():
    codec = observation_codec("CA006158731")
    observation = Observation("CA006158731", date(2026, 12, 1), "TMAX", 56, "", "", "C", "1200")

    line = codec.serialize(observation)

    assert line == "CAN06158731,20261201,TMAX,56,,,C,1200"
    assert codec.deserialize(line) == observation

    station = Station("ACW00011604", 17.1167, -61.7833, 10.1, "", "ST JOHNS COOLIDGE FLD", "", "")
    inventory = InventoryEntry("ACW00011604", "TMAX", 1949, 1949)
    country = Country("CA", "Canada")

    for record, codec in (
        (station, STATION_CODEC),
        (inventory, INVENTORY_CODEC),
        (country, COUNTRY_CODEC),
    ):
        line = codec.serialize(record)
        assert codec.deserialize(line) == record

    assert len(STATION_CODEC.serialize(station)) == 85
    assert len(INVENTORY_CODEC.serialize(inventory)) == 45

    canada_station = Station(
        "CA006158731", 43.6767, -79.6306, 173.4, "ON", "TORONTO INTL A", "", ""
    )
    canada_inventory = InventoryEntry("CA006158731", "TMAX", 1957, 2026)

    for record, codec in (
        (canada_station, STATION_CODEC),
        (canada_inventory, INVENTORY_CODEC),
    ):
        line = codec.serialize(record)
        assert line.startswith("CAN06158731")
        assert codec.deserialize(line) == record
