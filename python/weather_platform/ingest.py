from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import sys
from collections import Counter
from collections.abc import Callable, Hashable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb

from .config import load_config
from .ghcnd import (
    COUNTRY_CODEC,
    INVENTORY_CODEC,
    PARSER_VERSION,
    STATION_CODEC,
    Codec,
    Issue,
    observation_codec,
    observation_key,
    read_batches,
)
from .landing import LandingStore
from .schema import (
    ALL_TABLES,
    COUNTRIES,
    INVENTORY,
    ISSUES,
    LEDGER,
    OBSERVATIONS,
    STATIONS,
    WATERMARK,
    Table,
)

Status = Literal["loaded", "skipped", "ignored", "failed"]
STATUSES: tuple[Status, ...] = ("loaded", "skipped", "ignored", "failed")
BATCH_SIZE = 10_000


@dataclass(frozen=True)
class FileFormat:
    codec: Codec[Any]
    table: Table
    key: Callable[[Any], Hashable] | None = None


REFERENCE_FORMATS = {
    "ghcnd-stations.txt": FileFormat(STATION_CODEC, STATIONS),
    "ghcnd-inventory.txt": FileFormat(INVENTORY_CODEC, INVENTORY),
    "ghcnd-countries.txt": FileFormat(COUNTRY_CODEC, COUNTRIES),
}


@dataclass(frozen=True)
class FileOutcome:
    logical_name: str
    status: Status
    rows: int = 0
    issues: int = 0
    error: str | None = None


class IngestError(RuntimeError):
    def __init__(self, message: str, outcomes: list[FileOutcome] | None = None) -> None:
        self.outcomes = outcomes or []
        super().__init__(message)


class NoRowsError(RuntimeError):
    def __init__(self, kind: str, issues: int) -> None:
        self.issues = issues
        super().__init__(f"no valid {kind} rows ({issues} issues)")


def _stamp(now: datetime) -> datetime:
    return now.astimezone(UTC).replace(tzinfo=None)


def _connect(warehouse: Path) -> duckdb.DuckDBPyConnection:
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(warehouse))
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS quality")
    for table in ALL_TABLES:
        conn.execute(table.ddl)
    return conn


@contextmanager
def _transaction(conn: duckdb.DuckDBPyConnection) -> Iterator[None]:
    conn.execute("BEGIN TRANSACTION")
    try:
        yield
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _already_loaded(conn: duckdb.DuckDBPyConnection, logical_name: str, sha: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM raw.ingest_ledger"
        " WHERE logical_name = ? AND sha256 = ? AND parser_version = ?",
        [logical_name, sha, PARSER_VERSION],
    ).fetchone()
    return row is not None


def _insert_ledger(
    conn: duckdb.DuckDBPyConnection,
    logical_name: str,
    sha: str,
    rows: int,
    issues: int,
    run_id: str,
    stamp: datetime,
) -> None:
    conn.execute(
        LEDGER.insert,
        LEDGER.row(
            {
                "logical_name": logical_name,
                "sha256": sha,
                "parser_version": PARSER_VERSION,
                "rows_loaded": rows,
                "issues": issues,
                "run_id": run_id,
                "ingested_at": stamp,
            }
        ),
    )


def _insert_issues(
    conn: duckdb.DuckDBPyConnection,
    logical_name: str,
    sha: str,
    issues: list[Issue],
    stamp: datetime,
) -> None:
    if not issues:
        return
    conn.executemany(
        ISSUES.insert,
        [
            ISSUES.row(
                {
                    "logical_name": logical_name,
                    "sha256": sha,
                    "line_number": issue.line_number,
                    "rule": issue.rule,
                    "detail": issue.detail,
                    "ingested_at": stamp,
                }
            )
            for issue in issues
        ],
    )


def _record_values(table: Table, record: Any, sha: str, stamp: datetime) -> tuple[Any, ...]:
    return table.row(asdict(record) | {"file_sha256": sha, "ingested_at": stamp})


@contextmanager
def _open_lines(path: Path) -> Iterator[Iterable[str]]:
    if path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8") as lines:
            yield lines
    else:
        with path.open(encoding="utf-8") as lines:
            yield lines


def _format(entry: dict[str, Any]) -> FileFormat:
    if entry["kind"] == "observation":
        return FileFormat(observation_codec(entry["logical_name"]), OBSERVATIONS, observation_key)
    return REFERENCE_FORMATS[entry["logical_name"]]


def _load(
    conn: duckdb.DuckDBPyConnection,
    entry: dict[str, Any],
    path: Path,
    sha: str,
    run_id: str,
    stamp: datetime,
) -> tuple[int, int]:
    fmt = _format(entry)
    logical_name = entry["logical_name"]
    rows_loaded = 0
    issues_loaded = 0
    latest: date | None = None

    with _transaction(conn):
        with _open_lines(path) as lines:
            for rows, issues in read_batches(lines, fmt.codec, batch_size=BATCH_SIZE, key=fmt.key):
                if rows:
                    conn.executemany(
                        fmt.table.insert,
                        [_record_values(fmt.table, row, sha, stamp) for row in rows],
                    )
                _insert_issues(conn, logical_name, sha, issues, stamp)
                rows_loaded += len(rows)
                issues_loaded += len(issues)
                if entry["kind"] == "observation" and rows:
                    batch_max = max(row.date for row in rows)
                    latest = batch_max if latest is None else max(latest, batch_max)

        if not rows_loaded:
            raise NoRowsError(entry["kind"], issues_loaded)
        if entry["kind"] == "observation":
            conn.execute(
                WATERMARK.upsert,
                WATERMARK.row(
                    {
                        "station_id": logical_name,
                        "max_date": latest,
                        "file_sha256": sha,
                        "updated_at": stamp,
                    }
                ),
            )
        _insert_ledger(conn, logical_name, sha, rows_loaded, issues_loaded, run_id, stamp)

    return rows_loaded, issues_loaded


def _ingest_entry(
    conn: duckdb.DuckDBPyConnection,
    store: LandingStore,
    entry: dict[str, Any],
    run_id: str,
    stamp: datetime,
) -> FileOutcome:
    logical_name = entry["logical_name"]
    kind = entry["kind"]

    if kind == "reference" and logical_name not in REFERENCE_FORMATS:
        return FileOutcome(logical_name, "ignored")

    sha = entry["sha256"]
    if _already_loaded(conn, logical_name, sha):
        return FileOutcome(logical_name, "skipped")

    path = store.root / entry["relative_path"]
    try:
        digest = _sha256(path)
    except OSError as exc:
        return FileOutcome(logical_name, "failed", error=f"cannot read landed file: {exc}")
    if digest != sha:
        return FileOutcome(logical_name, "failed", error="sha256 mismatch with manifest")

    try:
        rows, issues = _load(conn, entry, path, sha, run_id, stamp)
    except NoRowsError as exc:
        return FileOutcome(logical_name, "failed", error=str(exc))
    except (OSError, EOFError, UnicodeDecodeError) as exc:
        return FileOutcome(logical_name, "failed", error=f"cannot decode landed file: {exc}")
    except duckdb.Error as exc:
        return FileOutcome(logical_name, "failed", error=f"database error: {exc}")

    return FileOutcome(logical_name, "loaded", rows=rows, issues=issues)


def _read_manifest(path: Path) -> dict[str, Any]:
    try:
        data: dict[str, Any] = json.loads(path.read_text())
    except FileNotFoundError as exc:
        raise IngestError(f"manifest not found: {path}") from exc
    except json.JSONDecodeError as exc:
        raise IngestError(f"manifest {path.name} is not valid JSON: {exc}") from exc

    fetch_errors = data.get("errors") or []
    failed_entries = [entry for entry in data.get("files", []) if entry.get("status") == "failed"]
    if fetch_errors or failed_entries:
        count = max(len(fetch_errors), len(failed_entries))
        raise IngestError(f"manifest {path.name} reports {count} fetch failure(s)")
    return data


def ingest(
    *,
    store: LandingStore,
    warehouse: Path,
    manifest_path: Path,
    now: datetime | None = None,
) -> list[FileOutcome]:
    stamp = _stamp(now or datetime.now(UTC))
    manifest = _read_manifest(manifest_path)
    conn = _connect(warehouse)
    try:
        outcomes = [
            _ingest_entry(conn, store, entry, manifest["run_id"], stamp)
            for entry in manifest.get("files", [])
        ]
    finally:
        conn.close()

    failed = [outcome for outcome in outcomes if outcome.status == "failed"]
    if failed:
        details = "; ".join(f"{outcome.logical_name}: {outcome.error}" for outcome in failed)
        raise IngestError(f"{len(failed)} file(s) failed: {details}", outcomes)
    return outcomes


def _report(outcomes: list[FileOutcome]) -> list[str]:
    if not outcomes:
        return []

    lines = []
    for outcome in outcomes:
        if outcome.status == "loaded":
            detail = f" ({outcome.rows} rows, {outcome.issues} issues)"
        elif outcome.status == "failed":
            detail = f": {outcome.error}"
        else:
            detail = ""
        lines.append(f"{outcome.status:<8} {outcome.logical_name}{detail}")

    counts = Counter(outcome.status for outcome in outcomes)
    breakdown = ", ".join(f"{counts[status]} {status}" for status in STATUSES if counts[status])
    lines.append(f"ingested {len(outcomes)} files: {breakdown}")
    return lines


def _latest_manifest(store: LandingStore) -> Path:
    manifests = list((store.root / "manifests").glob("*.json"))
    if not manifests:
        raise IngestError(f"no manifests found under {store.root / 'manifests'}")
    return max(manifests, key=lambda path: path.stat().st_mtime)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load landed GHCN-Daily files into the warehouse.")
    parser.add_argument(
        "--config",
        default=os.environ.get("WEATHER_CONFIG", "/app/config/pipeline.yml"),
    )
    parser.add_argument("--landing-root", default=None)
    parser.add_argument(
        "--warehouse",
        default=os.environ.get("WEATHER_WAREHOUSE", "/data/warehouse/weather.duckdb"),
    )
    parser.add_argument(
        "--run-id", default=None, help="land run to ingest; defaults to the newest manifest"
    )
    args = parser.parse_args(argv)

    config = load_config(args.config)
    store = LandingStore(args.landing_root or config.landing.root)
    try:
        manifest_path = store.manifest_path(args.run_id) if args.run_id else _latest_manifest(store)
    except IngestError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"manifest {manifest_path.relative_to(store.root).as_posix()}")

    try:
        outcomes = ingest(
            store=store,
            warehouse=Path(args.warehouse),
            manifest_path=manifest_path,
        )
    except IngestError as exc:
        for line in _report(exc.outcomes):
            print(line)
        print(f"error: {exc}", file=sys.stderr)
        return 1

    for line in _report(outcomes):
        print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
