"""GHCN-Daily station id forms.

The by_station observation files use ``CA0dddddddd`` ids, while the NCEI
by_station filenames still use the legacy ``CANdddddddd`` form. Both
directions live here so every caller shares one rule.
"""


def _swap_prefix(station_id: str, source: str, target: str) -> str:
    station_id = station_id.strip()
    if station_id.startswith(source) and len(station_id) == 11 and station_id[3:].isdigit():
        return target + station_id[3:]
    return station_id


def normalize_station_id(station_id: str) -> str:
    """Map legacy ``CANdddddddd`` onto the observation-file form ``CA0dddddddd``."""
    return _swap_prefix(station_id, "CAN", "CA0")


def legacy_station_id(station_id: str) -> str:
    """Map ``CA0dddddddd`` back to the legacy ``CANdddddddd`` file-name form."""
    return _swap_prefix(station_id, "CA0", "CAN")
