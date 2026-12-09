"""GHCN-Daily station id forms.

Since v3.35 the by_station observation files use ``CA0dddddddd`` ids while the
metadata files and the NCEI by_station filenames still use the legacy
``CANdddddddd`` form. Both directions live here so every caller shares one rule.
"""

from __future__ import annotations


def normalize_station_id(station_id: str) -> str:
    """Map legacy ``CANdddddddd`` onto the observation-file form ``CA0dddddddd``."""
    station_id = station_id.strip()
    if (
        station_id.startswith("CAN")
        and len(station_id) == 11
        and station_id[3:].isdigit()
    ):
        return "CA0" + station_id[3:]
    return station_id


def legacy_station_id(station_id: str) -> str:
    """Map ``CA0dddddddd`` back to the legacy ``CANdddddddd`` file-name form."""
    station_id = station_id.strip()
    if (
        station_id.startswith("CA0")
        and len(station_id) == 11
        and station_id[3:].isdigit()
    ):
        return "CAN" + station_id[3:]
    return station_id
