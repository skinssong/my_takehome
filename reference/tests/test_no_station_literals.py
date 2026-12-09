"""Static guard: no challenge station may be named in dbt SQL.

Station and element selection has to stay in config and metadata. This test is
itself config-driven: it reads the configured targets and asserts neither the
station id nor the metro name appears anywhere under dbt_project/ outside the
build output directories.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from weather_platform.config import REPO_ROOT, load_config

DBT_ROOT = REPO_ROOT / "dbt_project"
SKIP_PARTS = {"target", "dbt_packages", "logs"}
STATION_ID_PATTERN = re.compile(r"CA0\d{8}")


def _sql_files() -> list[Path]:
    return [
        path
        for path in DBT_ROOT.rglob("*.sql")
        if not SKIP_PARTS.intersection(path.relative_to(DBT_ROOT).parts)
    ]


@pytest.fixture(scope="module")
def config():
    return load_config()


def test_dbt_project_has_sql_to_scan():
    assert _sql_files(), "expected dbt models, macros or tests to scan"


def test_no_configured_station_id_appears_in_dbt_sql():
    offenders = []
    for path in _sql_files():
        text = path.read_text(encoding="utf-8")
        for match in STATION_ID_PATTERN.findall(text):
            offenders.append(f"{path.relative_to(REPO_ROOT)}: {match}")
    assert not offenders, "station ids must come from raw.raw_targets, not SQL: " + "; ".join(
        offenders
    )


def test_no_configured_metro_name_appears_in_dbt_sql(config):
    offenders = []
    for path in _sql_files():
        lowered = path.read_text(encoding="utf-8").lower()
        for target in config.targets:
            if target.metro.lower() in lowered:
                offenders.append(f"{path.relative_to(REPO_ROOT)}: {target.metro}")
    assert not offenders, "metro names must come from raw.raw_targets, not SQL: " + "; ".join(
        offenders
    )
