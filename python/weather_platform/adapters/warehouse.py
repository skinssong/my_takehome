"""Warehouse connections, schema bootstrap, and timestamps shared by stages."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from weather_platform.domain.tables import ALL_TABLES, APP_TABLES


def stamp(now: datetime | None = None) -> datetime:
    """UTC timestamp without tzinfo, as stored in warehouse columns."""
    return (now or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)


def connect(path: str | Path) -> duckdb.DuckDBPyConnection:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(path))
    ensure_schemas(conn)
    return conn


def ensure_schemas(conn: duckdb.DuckDBPyConnection) -> None:
    for schema in ("raw", "quality", "narrative"):
        conn.execute(f"create schema if not exists {schema}")
    for table in (*ALL_TABLES, *APP_TABLES):
        conn.execute(table.ddl)


@contextmanager
def transaction(conn: duckdb.DuckDBPyConnection) -> Iterator[None]:
    conn.execute("BEGIN TRANSACTION")
    try:
        yield
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")
