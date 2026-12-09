import pytest

from weather_platform.station_ids import legacy_station_id, normalize_station_id


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("CAN06158731", "CA006158731"),
        ("  CAN06158731  ", "CA006158731"),
        ("CA006158731", "CA006158731"),
        ("  CA006158731  ", "CA006158731"),
        ("CA00615873", "CA00615873"),
        ("CAN0615873", "CAN0615873"),
        ("CANABC58731", "CANABC58731"),
        ("", ""),
    ],
)
def test_normalize_station_id(raw, expected):
    assert normalize_station_id(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("CA006158731", "CAN06158731"),
        ("  CA006158731  ", "CAN06158731"),
        ("CAN06158731", "CAN06158731"),
        ("CA00615873", "CA00615873"),
        ("CA0ABCDEFGH", "CA0ABCDEFGH"),
        ("", ""),
    ],
)
def test_legacy_station_id(raw, expected):
    assert legacy_station_id(raw) == expected
