"""Download the GHCN files and load them into DuckDB `raw` tables.

Parsing lives here rather than in SQL so the two awkward formats - the
fixed-width station and inventory files - are unit-testable pure functions.
Everything downstream (dbt staging) sees typed, trimmed columns.
"""

from __future__ import annotations

import csv
import gzip
import sys
import tempfile
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import duckdb

from .config import METADATA_FILES, PipelineConfig, get_config
from .sources import fetch_metadata_files, fetch_station_file

# Fixed-width column boundaries from GHCN readme.txt (1-based, inclusive).
STATION_FIELDS = {
    "station_id": (1, 11),
    "latitude": (13, 20),
    "longitude": (22, 30),
    "elevation_m": (32, 37),
    "province": (39, 40),
    "name": (42, 71),
    "gsn_flag": (73, 75),
    "hcn_flag": (77, 79),
    "wmo_id": (81, 85),
}

INVENTORY_FIELDS = {
    "station_id": (1, 11),
    "latitude": (13, 20),
    "longitude": (22, 30),
    "element": (32, 35),
    "first_year": (37, 40),
    "last_year": (42, 45),
}

OBSERVATION_COLUMNS = 8


def _slice(line: str, span: tuple[int, int]) -> str:
    start, end = span
    return line[start - 1 : end].strip()


def _to_float(value: str) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _to_int(value: str) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def normalize_station_id(station_id: str) -> str:
    """Map GHCN v3.35 legacy `CANdddddddd` ids to the observation-file form.

    ghcnd-stations.txt and ghcnd-inventory.txt still use `CAN06158731` while the
    by_station observation files use `CA006158731`. The rule is
    CAN + dddddddd -> CA0 + dddddddd. Anything already normalised passes
    through untouched.
    """
    station_id = station_id.strip()
    if (
        station_id.startswith("CAN")
        and len(station_id) == 11
        and station_id[3:].isdigit()
    ):
        return "CA0" + station_id[3:]
    return station_id


def parse_station_line(line: str) -> dict[str, object] | None:
    if not line.strip():
        return None
    record: dict[str, object] = {
        "station_id": _slice(line, STATION_FIELDS["station_id"]),
        "latitude": _to_float(_slice(line, STATION_FIELDS["latitude"])),
        "longitude": _to_float(_slice(line, STATION_FIELDS["longitude"])),
        "elevation_m": _to_float(_slice(line, STATION_FIELDS["elevation_m"])),
        "province": _slice(line, STATION_FIELDS["province"]) or None,
        "name": _slice(line, STATION_FIELDS["name"]) or None,
        "wmo_id": _slice(line, STATION_FIELDS["wmo_id"]) or None,
    }
    if not record["station_id"]:
        return None
    record["normalized_station_id"] = normalize_station_id(str(record["station_id"]))
    return record


def parse_inventory_line(line: str) -> dict[str, object] | None:
    if not line.strip():
        return None
    record: dict[str, object] = {
        "station_id": _slice(line, INVENTORY_FIELDS["station_id"]),
        "latitude": _to_float(_slice(line, INVENTORY_FIELDS["latitude"])),
        "longitude": _to_float(_slice(line, INVENTORY_FIELDS["longitude"])),
        "element": _slice(line, INVENTORY_FIELDS["element"]),
        "first_year": _to_int(_slice(line, INVENTORY_FIELDS["first_year"])),
        "last_year": _to_int(_slice(line, INVENTORY_FIELDS["last_year"])),
    }
    if not record["station_id"] or not record["element"]:
        return None
    record["normalized_station_id"] = normalize_station_id(str(record["station_id"]))
    return record


def csv_has_header(first_row: list[str] | None) -> bool:
    """Return True when the first CSV record is the documented header row."""
    if not first_row:
        return False
    return first_row[0].strip().upper() == "ID"


def parse_observation_row(row: list[str]) -> tuple | None:
    cells = (list(row) + [""] * OBSERVATION_COLUMNS)[:OBSERVATION_COLUMNS]
    station_id, obs_date, element, value, m_flag, q_flag, s_flag, obs_time = (
        cell.strip() for cell in cells
    )
    if not station_id or not obs_date or not element:
        return None
    return (
        station_id,
        obs_date,
        element,
        _to_int(value),
        m_flag or None,
        q_flag or None,
        s_flag or None,
        obs_time or None,
    )


def read_station_observations(path: Path) -> tuple[bool, list[tuple]]:
    with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        first = next(reader, None)
        has_header = csv_has_header(first)
        rows: list[tuple] = []
        if first is not None and not has_header:
            parsed = parse_observation_row(first)
            if parsed:
                rows.append(parsed)
        for row in reader:
            parsed = parse_observation_row(row)
            if parsed:
                rows.append(parsed)
    return has_header, rows


def read_fixed_width(path: Path, parser) -> list[dict[str, object]]:
    records = []
    with path.open(encoding="utf-8", errors="replace") as handle:
        for line in handle:
            record = parser(line.rstrip("\n"))
            if record:
                records.append(record)
    return records


def read_countries(path: Path) -> list[tuple[str, str]]:
    rows = []
    with path.open(encoding="utf-8", errors="replace") as handle:
        for line in handle:
            line = line.rstrip("\n")
            if len(line) < 3:
                continue
            rows.append((line[:2].strip(), line[3:].strip()))
    return rows


def read_readme(path: Path) -> list[tuple[str]]:
    with path.open(encoding="utf-8", errors="replace") as handle:
        return [(line.rstrip("\n"),) for line in handle]


DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE OR REPLACE TABLE raw.raw_observations (
    station_id VARCHAR,
    obs_date VARCHAR,
    element VARCHAR,
    value BIGINT,
    m_flag VARCHAR,
    q_flag VARCHAR,
    s_flag VARCHAR,
    obs_time VARCHAR,
    source_file VARCHAR,
    ingested_at TIMESTAMP
);
CREATE OR REPLACE TABLE raw.raw_stations (
    station_id VARCHAR,
    normalized_station_id VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    elevation_m DOUBLE,
    province VARCHAR,
    name VARCHAR,
    wmo_id VARCHAR,
    source_file VARCHAR,
    ingested_at TIMESTAMP
);
CREATE OR REPLACE TABLE raw.raw_inventory (
    station_id VARCHAR,
    normalized_station_id VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    element VARCHAR,
    first_year INTEGER,
    last_year INTEGER,
    source_file VARCHAR,
    ingested_at TIMESTAMP
);
CREATE OR REPLACE TABLE raw.raw_countries (
    code VARCHAR,
    name VARCHAR,
    source_file VARCHAR,
    ingested_at TIMESTAMP
);
CREATE OR REPLACE TABLE raw.raw_readme (
    content VARCHAR,
    ingested_at TIMESTAMP
);
CREATE OR REPLACE TABLE raw.raw_targets (
    station_id VARCHAR,
    metro VARCHAR,
    ingested_at TIMESTAMP
);
CREATE OR REPLACE TABLE raw.raw_element_units (
    element VARCHAR,
    column_name VARCHAR,
    divisor DOUBLE,
    unit VARCHAR,
    ordinal INTEGER
);
CREATE OR REPLACE TABLE raw.raw_element_allowlist (
    element VARCHAR
);
CREATE OR REPLACE TABLE raw.raw_config (
    key VARCHAR,
    value VARCHAR
);
"""


@dataclass
class IngestStats:
    station_id: str
    metro: str
    rows: int
    has_header: bool
    duplicates: int
    invalid_dates: int
    qflag_rows: int
    missing_values: int
    outside_window: int
    elements: int
    first_date: str | None
    last_date: str | None



STATION_COLUMNS = {
    "station_id": "VARCHAR",
    "normalized_station_id": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
    "elevation_m": "DOUBLE",
    "province": "VARCHAR",
    "name": "VARCHAR",
    "wmo_id": "VARCHAR",
    "source_file": "VARCHAR",
    "ingested_at": "TIMESTAMP",
}

INVENTORY_COLUMNS = {
    "station_id": "VARCHAR",
    "normalized_station_id": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
    "element": "VARCHAR",
    "first_year": "INTEGER",
    "last_year": "INTEGER",
    "source_file": "VARCHAR",
    "ingested_at": "TIMESTAMP",
}

COUNTRY_COLUMNS = {
    "code": "VARCHAR",
    "name": "VARCHAR",
    "source_file": "VARCHAR",
    "ingested_at": "TIMESTAMP",
}

README_COLUMNS = {"content": "VARCHAR", "ingested_at": "TIMESTAMP"}

OBSERVATION_LOAD_COLUMNS = {
    "station_id": "VARCHAR",
    "obs_date": "VARCHAR",
    "element": "VARCHAR",
    "value": "BIGINT",
    "m_flag": "VARCHAR",
    "q_flag": "VARCHAR",
    "s_flag": "VARCHAR",
    "obs_time": "VARCHAR",
    "source_file": "VARCHAR",
    "ingested_at": "TIMESTAMP",
}


def _to_cell(value: object) -> object:
    """Flatten control characters so a tab-delimited staging file stays parseable."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value.replace("\t", " ").replace("\n", " ").replace("\r", " ")
    return str(value)


def _bulk_load(
    connection: duckdb.DuckDBPyConnection,
    table: str,
    columns: dict[str, str],
    rows: list[tuple],
    staging_dir: Path,
    name: str,
) -> None:
    """Stage rows as tab-delimited text and let DuckDB read them in bulk."""
    if not rows:
        return
    path = staging_dir / f"{name}.tsv"
    text = "\n".join(
        "\t".join(_to_cell(value) for value in row) for row in rows
    )
    path.write_text(text + "\n", encoding="utf-8")
    column_spec = ", ".join(
        f"'{column}': '{column_type}'" for column, column_type in columns.items()
    )
    connection.execute(
        f"INSERT INTO {table} SELECT * FROM read_csv("
        f"?, header=false, columns={{{column_spec}}}, delim='\t', quote='', "
        f"escape='', nullstr='')",
        [str(path)],
    )
    path.unlink(missing_ok=True)


def _insert_many(
    connection: duckdb.DuckDBPyConnection, sql: str, rows: list[tuple]
) -> None:
    """executemany rejects an empty parameter list; skip when there is nothing."""
    if rows:
        connection.executemany(sql, rows)


def _parse_obs_date(value: str) -> date | None:
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except (TypeError, ValueError):
        return None


def is_missing_value(value: int | None, threshold: int) -> bool:
    return value is None or value <= threshold


def load_raw(config: PipelineConfig, *, force: bool = False) -> list[IngestStats]:
    print(f"Config: {config.path}")
    print(f"Window: {config.window_start} .. {config.window_end}")
    print(f"Targets: {len(config.targets)} station(s)")

    print("\nDownloading (primary endpoint first, S3 mirror as fallback):")
    station_paths = {}
    for target in config.targets:
        station_paths[target.station_id] = fetch_station_file(
            config, target.station_id, force=force
        )
    metadata_paths = fetch_metadata_files(config, force=force)
    assert set(metadata_paths) == set(METADATA_FILES)

    ingested_at = datetime.now()
    config.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(config.duckdb_path))
    try:
        connection.execute(DDL)

        stations = read_fixed_width(metadata_paths["ghcnd-stations.txt"], parse_station_line)
        inventory = read_fixed_width(
            metadata_paths["ghcnd-inventory.txt"], parse_inventory_line
        )
        countries = read_countries(metadata_paths["ghcnd-countries.txt"])
        readme = read_readme(metadata_paths["readme.txt"])

        print("\nLoading raw tables:")
        with tempfile.TemporaryDirectory(prefix="weather-load-") as staging:
            staging_dir = Path(staging)
            _insert_many(
                connection,
                "INSERT INTO raw.raw_targets VALUES (?, ?, ?)",
                [(t.station_id, t.metro, ingested_at) for t in config.targets],
            )
            _insert_many(
                connection,
                "INSERT INTO raw.raw_element_units VALUES (?, ?, ?, ?, ?)",
                [
                    (u.element, u.column, u.divisor, u.unit, ordinal)
                    for ordinal, u in enumerate(config.element_units.values())
                ],
            )
            _insert_many(
                connection,
                "INSERT INTO raw.raw_element_allowlist VALUES (?)",
                [(element,) for element in config.element_allowlist],
            )
            _insert_many(
                connection,
                "INSERT INTO raw.raw_config VALUES (?, ?)", config.config_rows()
            )

            _bulk_load(
                connection,
                "raw.raw_stations",
                STATION_COLUMNS,
                [
                    (
                        r["station_id"],
                        r["normalized_station_id"],
                        r["latitude"],
                        r["longitude"],
                        r["elevation_m"],
                        r["province"],
                        r["name"],
                        r["wmo_id"],
                        "ghcnd-stations.txt",
                        ingested_at,
                    )
                    for r in stations
                ],
                staging_dir,
                "stations",
            )
            _bulk_load(
                connection,
                "raw.raw_inventory",
                INVENTORY_COLUMNS,
                [
                    (
                        r["station_id"],
                        r["normalized_station_id"],
                        r["latitude"],
                        r["longitude"],
                        r["element"],
                        r["first_year"],
                        r["last_year"],
                        "ghcnd-inventory.txt",
                        ingested_at,
                    )
                    for r in inventory
                ],
                staging_dir,
                "inventory",
            )
            _bulk_load(
                connection,
                "raw.raw_countries",
                COUNTRY_COLUMNS,
                [(code, name, "ghcnd-countries.txt", ingested_at) for code, name in countries],
                staging_dir,
                "countries",
            )
            _bulk_load(
                connection,
                "raw.raw_readme",
                README_COLUMNS,
                [(line, ingested_at) for (line,) in readme],
                staging_dir,
                "readme",
            )
            print(f"  raw_stations   {len(stations):>8,} rows")
            print(f"  raw_inventory  {len(inventory):>8,} rows")
            print(f"  raw_countries  {len(countries):>8,} rows")
            print(f"  raw_readme     {len(readme):>8,} rows")

            stats: list[IngestStats] = []
            for target in config.targets:
                path = station_paths[target.station_id]
                has_header, rows = read_station_observations(path)
                _bulk_load(
                    connection,
                    "raw.raw_observations",
                    OBSERVATION_LOAD_COLUMNS,
                    [(*row, path.name, ingested_at) for row in rows],
                    staging_dir,
                    f"observations-{target.station_id}",
                )
                stats.append(
                    _station_stats(
                        target.station_id, target.metro, path, has_header, rows, config
                    )
                )
                print(
                    f"  raw_observations {target.station_id} "
                    f"{len(rows):>7,} rows (header={has_header})"
                )

        total = connection.execute(
            "SELECT count(*) FROM raw.raw_observations"
        ).fetchone()[0]
        print(f"  raw_observations total {total:>7,} rows")

        print("\nIngest quality checks:")
        problems = _check_ingest(
            connection, config, stats, stations, inventory, metadata_paths
        )
        if problems:
            detail = "\n  ".join(problems)
            raise SystemExit(f"ingest quality checks failed:\n  {detail}")

        return stats
    finally:
        connection.close()


def _station_stats(
    station_id: str,
    metro: str,
    path: Path,
    has_header: bool,
    rows: list[tuple],
    config: PipelineConfig,
) -> IngestStats:
    seen: set[tuple[str, str, str]] = set()
    duplicates = invalid_dates = qflags = missing = outside = 0
    elements: set[str] = set()
    dates: list[date] = []
    for sid, obs_date, element, value, _m, q_flag, _s, _t in rows:
        parsed_date = _parse_obs_date(obs_date)
        if parsed_date is None:
            invalid_dates += 1
        else:
            dates.append(parsed_date)
            if not (config.window_start <= parsed_date <= config.window_end):
                outside += 1
        if q_flag:
            qflags += 1
        if is_missing_value(value, config.missing_value_threshold):
            missing += 1
        elements.add(element)
        key = (sid, obs_date, element)
        if key in seen:
            duplicates += 1
        else:
            seen.add(key)
    return IngestStats(
        station_id=station_id,
        metro=metro,
        rows=len(rows),
        has_header=has_header,
        duplicates=duplicates,
        invalid_dates=invalid_dates,
        qflag_rows=qflags,
        missing_values=missing,
        outside_window=outside,
        elements=len(elements),
        first_date=min(dates).isoformat() if dates else None,
        last_date=max(dates).isoformat() if dates else None,
    )


def _check_ingest(
    connection: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
    stats: list[IngestStats],
    stations: list[dict[str, object]],
    inventory: list[dict[str, object]],
    metadata_paths: dict[str, Path],
) -> list[str]:
    problems: list[str] = []

    known_stations = {str(r["normalized_station_id"]) for r in stations}
    for stat in stats:
        print(
            f"  {stat.station_id} {stat.metro:<9} rows={stat.rows:<7,} "
            f"elements={stat.elements} range={stat.first_date}..{stat.last_date} "
            f"dupes={stat.duplicates} invalid_dates={stat.invalid_dates} "
            f"qflag={stat.qflag_rows} missing={stat.missing_values} "
            f"outside_window={stat.outside_window}"
        )
        if stat.rows == 0:
            problems.append(f"{stat.station_id}: observation file produced zero rows")
        if stat.invalid_dates:
            problems.append(f"{stat.station_id}: {stat.invalid_dates} unparseable dates")
        if stat.station_id not in known_stations:
            problems.append(f"{stat.station_id}: missing from ghcnd-stations.txt")

    configured = set(config.station_ids)
    inventory_stations = {str(r["normalized_station_id"]) for r in inventory}
    for station_id in sorted(configured - inventory_stations):
        problems.append(f"{station_id}: missing from ghcnd-inventory.txt")

    mismatched = connection.execute(
        """
        SELECT count(*) FROM raw.raw_observations o
        WHERE NOT EXISTS (
            SELECT 1 FROM raw.raw_targets t WHERE t.station_id = o.station_id
        )
        """
    ).fetchone()[0]
    if mismatched:
        problems.append(f"{mismatched} observation rows carry an unconfigured station_id")

    unknown_elements = connection.execute(
        """
        SELECT DISTINCT o.element FROM raw.raw_observations o
        WHERE NOT EXISTS (
            SELECT 1 FROM raw.raw_element_units u WHERE u.element = o.element
        )
        """
    ).fetchall()
    if unknown_elements:
        names = ", ".join(row[0] for row in unknown_elements)
        problems.append(f"elements with no unit mapping in config: {names}")

    observed_but_not_in_inventory = connection.execute(
        """
        SELECT o.station_id, o.element, count(*) AS rows
        FROM raw.raw_observations o
        WHERE NOT EXISTS (
            SELECT 1 FROM raw.raw_inventory i
            WHERE i.normalized_station_id = o.station_id AND i.element = o.element
        )
        GROUP BY 1, 2 ORDER BY 1, 2
        """
    ).fetchall()
    for station_id, element, rows in observed_but_not_in_inventory:
        print(f"  note: {station_id} {element} observed {rows} rows but absent from inventory")

    listed_not_observed = connection.execute(
        """
        SELECT t.metro, u.element
        FROM raw.raw_targets t
        JOIN raw.raw_inventory i ON i.normalized_station_id = t.station_id
        JOIN raw.raw_element_units u ON u.element = i.element
        WHERE NOT EXISTS (
            SELECT 1 FROM raw.raw_observations o
            WHERE o.station_id = t.station_id AND o.element = u.element
        )
        ORDER BY 1, 2
        """
    ).fetchall()
    for metro, element in listed_not_observed:
        print(f"  note: {metro} inventory lists {element} with no observations")

    readme_text = (metadata_paths["readme.txt"]).read_text(encoding="utf-8", errors="replace")
    if "CA Canada" not in readme_text and "\nCA Canada" not in readme_text:
        # ghcnd-countries.txt holds this mapping; readme wording varies by release.
        ca = connection.execute(
            "SELECT name FROM raw.raw_countries WHERE code = 'CA'"
        ).fetchone()
        if not ca:
            problems.append("country code CA is missing from ghcnd-countries.txt")
    return problems


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    force = "--force" in argv
    config = get_config()
    load_raw(config, force=force)
    print(f"\nDuckDB: {config.duckdb_path}")
    print("Ingest complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
