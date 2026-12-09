"""Unit scaling and the GHCN missing-value sentinel."""

from __future__ import annotations

import pytest

from weather_platform.config import load_config
from weather_platform.ingest import is_missing_value


@pytest.fixture(scope="module")
def units():
    return load_config().element_units


def test_temperature_is_tenths_of_a_degree(units):
    assert units["TMAX"].scale(253) == pytest.approx(25.3)
    assert units["TMIN"].scale(-14) == pytest.approx(-1.4)
    assert units["TAVG"].scale(89) == pytest.approx(8.9)
    assert units["TMAX"].unit == "°C"
    assert units["TMAX"].column == "tmax_c"


def test_precipitation_is_tenths_of_a_millimetre(units):
    assert units["PRCP"].scale(12) == pytest.approx(1.2)
    assert units["PRCP"].unit == "mm"
    assert units["PRCP"].column == "prcp_mm"


def test_snow_and_depth_are_millimetres(units):
    assert units["SNOW"].scale(35) == pytest.approx(35.0)
    assert units["SNWD"].scale(120) == pytest.approx(120.0)
    assert units["SNOW"].divisor == 1


def test_wind_speed_is_tenths_of_a_metre_per_second(units):
    assert units["WSFG"].scale(420) == pytest.approx(42.0)
    assert units["WSFG"].unit == "m/s"
    assert units["WDFG"].scale(310) == pytest.approx(310.0)


def test_missing_sentinel_is_treated_as_missing():
    assert is_missing_value(-9999, -9999) is True
    assert is_missing_value(-10000, -9999) is True
    assert is_missing_value(None, -9999) is True
    assert is_missing_value(-9998, -9999) is False
    assert is_missing_value(0, -9999) is False
    assert is_missing_value(253, -9999) is False
