import gzip
import hashlib
import json
from collections import Counter
from collections.abc import Callable, Hashable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal, Self

import duckdb

from weather_platform.adapters.store import LandingStore, Manifest, ManifestEntry
from weather_platform.adapters.warehouse import stamp, transaction
from weather_platform.domain.ghcnd import (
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
from weather_platform.domain.tables import (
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

    @classmethod
    def from_entry(cls, entry: ManifestEntry) -> Self:
        if entry.kind == "observation":
            return cls(observation_codec(entry.logical_name), OBSERVATIONS, observation_key)
        return REFERENCE_FORMATS[entry.logical_name]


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
    ingested_at: datetime,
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
                "ingested_at": ingested_at,
            }
        ),
    )


def _insert_issues(
    conn: duckdb.DuckDBPyConnection,
    logical_name: str,
    sha: str,
    issues: list[Issue],
    ingested_at: datetime,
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
                    "ingested_at": ingested_at,
                }
            )
            for issue in issues
        ],
    )


def _record_values(table: Table, record: Any, sha: str, ingested_at: datetime) -> tuple[Any, ...]:
    return table.row(asdict(record) | {"file_sha256": sha, "ingested_at": ingested_at})


@contextmanager
def _open_lines(path: Path) -> Iterator[Iterable[str]]:
    if path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8") as lines:
            yield lines
    else:
        with path.open(encoding="utf-8") as lines:
            yield lines


def _append_file(
    conn: duckdb.DuckDBPyConnection,
    entry: ManifestEntry,
    path: Path,
    *,
    run_id: str,
    ingested_at: datetime,
) -> tuple[int, int]:
    fmt = FileFormat.from_entry(entry)
    rows_loaded = 0
    issues_loaded = 0
    latest: date | None = None

    with transaction(conn):
        with _open_lines(path) as lines:
            for rows, issues in read_batches(lines, fmt.codec, batch_size=BATCH_SIZE, key=fmt.key):
                if rows:
                    conn.executemany(
                        fmt.table.insert,
                        [_record_values(fmt.table, row, entry.sha256, ingested_at) for row in rows],
                    )
                _insert_issues(conn, entry.logical_name, entry.sha256, issues, ingested_at)
                rows_loaded += len(rows)
                issues_loaded += len(issues)
                if entry.kind == "observation" and rows:
                    batch_max = max(row.date for row in rows)
                    latest = batch_max if latest is None else max(latest, batch_max)

        if not rows_loaded:
            raise NoRowsError(entry.kind, issues_loaded)
        if entry.kind == "observation":
            conn.execute(
                WATERMARK.upsert,
                WATERMARK.row(
                    {
                        "station_id": entry.logical_name,
                        "max_date": latest,
                        "file_sha256": entry.sha256,
                        "updated_at": ingested_at,
                    }
                ),
            )
        _insert_ledger(
            conn,
            entry.logical_name,
            entry.sha256,
            rows_loaded,
            issues_loaded,
            run_id,
            ingested_at,
        )

    return rows_loaded, issues_loaded


def load_file(
    conn: duckdb.DuckDBPyConnection,
    store: LandingStore,
    entry: ManifestEntry,
    *,
    run_id: str,
    ingested_at: datetime,
) -> FileOutcome:
    if entry.kind == "reference" and entry.logical_name not in REFERENCE_FORMATS:
        return FileOutcome(entry.logical_name, "ignored")

    if _already_loaded(conn, entry.logical_name, entry.sha256):
        return FileOutcome(entry.logical_name, "skipped")

    path = store.root / entry.relative_path
    try:
        digest = _sha256(path)
    except OSError as exc:
        return FileOutcome(entry.logical_name, "failed", error=f"cannot read landed file: {exc}")
    if digest != entry.sha256:
        return FileOutcome(entry.logical_name, "failed", error="sha256 mismatch with manifest")

    try:
        rows, issues = _append_file(conn, entry, path, run_id=run_id, ingested_at=ingested_at)
    except NoRowsError as exc:
        return FileOutcome(entry.logical_name, "failed", error=str(exc))
    except (OSError, EOFError, UnicodeDecodeError) as exc:
        return FileOutcome(entry.logical_name, "failed", error=f"cannot decode landed file: {exc}")
    except duckdb.Error as exc:
        return FileOutcome(entry.logical_name, "failed", error=f"database error: {exc}")

    return FileOutcome(entry.logical_name, "loaded", rows=rows, issues=issues)


def load_manifest(path: Path) -> Manifest:
    try:
        data = json.loads(path.read_text())
    except FileNotFoundError as exc:
        raise IngestError(f"manifest not found: {path}") from exc
    except json.JSONDecodeError as exc:
        raise IngestError(f"manifest {path.name} is not valid JSON: {exc}") from exc

    if not data.get("run_id"):
        raise IngestError(f"manifest {path.name} has no run_id")
    manifest = Manifest.from_dict(data)
    failed = [entry for entry in manifest.files if entry.status == "failed"]
    count = max(len(manifest.errors), len(failed))
    if count:
        raise IngestError(f"manifest {path.name} reports {count} fetch failure(s)")
    return manifest


def run(
    conn: duckdb.DuckDBPyConnection,
    store: LandingStore,
    manifest_path: Path,
    *,
    now: datetime | None = None,
) -> list[FileOutcome]:
    ingested_at = stamp(now)
    manifest = load_manifest(manifest_path)
    outcomes = [
        load_file(conn, store, entry, run_id=manifest.run_id, ingested_at=ingested_at)
        for entry in manifest.files
    ]

    failed = [outcome for outcome in outcomes if outcome.status == "failed"]
    if failed:
        details = "; ".join(f"{outcome.logical_name}: {outcome.error}" for outcome in failed)
        raise IngestError(f"{len(failed)} file(s) failed: {details}", outcomes)
    return outcomes


def report(outcomes: list[FileOutcome]) -> list[str]:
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


def latest_manifest(store: LandingStore) -> Path:
    manifests = list((store.root / "manifests").glob("*.json"))
    if not manifests:
        raise IngestError(f"no manifests found under {store.root / 'manifests'}; run land first")
    return max(manifests, key=lambda path: path.stat().st_mtime)
