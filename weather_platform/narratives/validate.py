"""Deterministic validation of generated narratives against the mart.

Every claimed fact must agree with the warehouse, the prose must name the place
and the date, and no element that was missing that day may be cited.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import date

from ..config import PipelineConfig, get_config
from .store import (
    NarrativeRow,
    connect,
    element_meta,
    ensure_schema,
    load_narratives,
    mart_record,
    replace_validation,
)

TOLERANCE = 0.1
MIN_SENTENCES = 2
MAX_SENTENCES = 4


def month_date_forms(value: date) -> list[str]:
    month_full = value.strftime("%B").lower()
    month_short = value.strftime("%b").lower()
    return [
        value.isoformat(),
        f"{month_full} {value.day}",
        f"{value.day} {month_full}",
        f"{month_full} {value.day:02d}",
        f"{month_short} {value.day}",
        f"{value.day} {month_short}",
        f"{month_full} {value.day}, {value.year}",
        f"{value.day} {month_full} {value.year}",
        f"{month_short} {value.day}, {value.year}",
    ]


def mentions_date(text: str, value: date) -> bool:
    lowered = text.lower()
    return any(form in lowered for form in month_date_forms(value))


def mentions_place(text: str, metro: str, station_name: str) -> bool:
    lowered = text.lower()
    return metro.lower() in lowered or station_name.lower() in lowered


def count_sentences(text: str) -> int:
    return len([part for part in re.split(r"(?<=[.!?])\s+", text.strip()) if part])


def fact_matches_mart(value: float, mart_value: float | None, tolerance: float = TOLERANCE) -> bool:
    if mart_value is None:
        return False
    return abs(value - mart_value) <= tolerance + 1e-9


def validate_row(
    row: NarrativeRow,
    mart: dict[str, object],
    element_columns: dict[str, str],
) -> list[tuple[str, bool, str]]:
    text = row.narrative or ""
    facts = json.loads(row.facts_json) if row.facts_json else []
    checks: list[tuple[str, bool, str]] = []

    checks.append(
        (
            "station_or_metro_mentioned",
            mentions_place(text, row.metro, str(mart.get("station_name") or "")),
            f"metro={row.metro!r} station_name={mart.get('station_name')!r}",
        )
    )

    checks.append(
        (
            "date_mentioned",
            mentions_date(text, row.obs_date),
            f"date={row.obs_date.isoformat()}",
        )
    )

    checks.append(
        (
            "facts_present",
            len(facts) > 0,
            f"{len(facts)} fact(s) returned",
        )
    )

    value_failures: list[str] = []
    observed_failures: list[str] = []
    for fact in facts:
        element = str(fact.get("element", "")).strip().upper()
        column = element_columns.get(element)
        if column is None:
            value_failures.append(f"{element}: not a known element")
            continue
        mart_value = mart.get(column)
        if mart_value is None:
            observed_failures.append(f"{element}: not observed on {row.obs_date}")
            continue
        try:
            claimed = float(fact.get("value"))
        except (TypeError, ValueError):
            value_failures.append(f"{element}: non-numeric value {fact.get('value')!r}")
            continue
        if not fact_matches_mart(claimed, float(mart_value)):
            value_failures.append(
                f"{element}: claimed {claimed} {fact.get('unit')} "
                f"but mart has {float(mart_value)} (tol {TOLERANCE})"
            )

    checks.append(
        (
            "facts_match_mart",
            not value_failures,
            "; ".join(value_failures) if value_failures else f"{len(facts)} fact(s) checked",
        )
    )
    checks.append(
        (
            "no_unobserved_element_cited",
            not observed_failures,
            "; ".join(observed_failures) if observed_failures else "no absent elements cited",
        )
    )

    sentences = count_sentences(text)
    checks.append(
        (
            "sentence_count_in_range",
            MIN_SENTENCES <= sentences <= MAX_SENTENCES,
            f"{sentences} sentence(s), expected {MIN_SENTENCES}-{MAX_SENTENCES}",
        )
    )
    return checks


def run_validate(args: argparse.Namespace) -> int:
    config: PipelineConfig = get_config()
    start = args.start or config.narratives.start
    end = args.end or config.narratives.end

    connection = connect(config.duckdb_path)
    try:
        ensure_schema(connection)
        meta = element_meta(connection)
        element_columns = {element: item.column_name for element, item in meta.items()}
        rows = load_narratives(
            connection,
            start,
            end,
            config.narratives.model,
            config.narratives.prompt_version,
        )
        if not rows:
            print(f"No narratives for {config.narratives.model} "
                  f"{config.narratives.prompt_version} between {start} and {end}.")
            return 0

        total = 0
        passed_rows = 0
        check_totals: dict[str, list[int]] = {}
        failures: list[str] = []

        for row in rows:
            if row.status != "ok" or not row.narrative:
                continue
            mart = mart_record(connection, row.station_id, row.obs_date)
            if mart is None:
                failures.append(
                    f"{row.station_id} {row.obs_date}: no mart row to validate against"
                )
                continue
            checks = validate_row(row, mart, element_columns)
            replace_validation(
                connection,
                station_id=row.station_id,
                obs_date=row.obs_date,
                model=row.model,
                prompt_version=row.prompt_version,
                checks=checks,
            )
            total += 1
            row_passed = all(passed for _, passed, _ in checks)
            passed_rows += int(row_passed)
            for name, passed, detail in checks:
                bucket = check_totals.setdefault(name, [0, 0])
                bucket[0] += 1
                bucket[1] += int(passed)
                if not passed:
                    failures.append(
                        f"{row.station_id} {row.obs_date} {name}: {detail}"
                    )

        if total == 0:
            print("No ok narratives to validate.")
            return 0

        print(f"Validated {total} narrative(s) for {config.narratives.model} "
              f"({config.narratives.prompt_version})")
        for name in sorted(check_totals):
            checked, passed = check_totals[name]
            print(f"  {name:<32} {passed}/{checked} passed")
        rate = passed_rows / total
        print(f"\nNarrative pass rate: {passed_rows}/{total} = {rate:.1%}")
        if failures:
            print("\nFailures:")
            for line in failures[:40]:
                print(f"  - {line}")
            if len(failures) > 40:
                print(f"  ... {len(failures) - 40} more")
        return 0 if passed_rows == total else 2
    finally:
        connection.close()
