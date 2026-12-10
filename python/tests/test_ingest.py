import gzip
import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pytest

from weather_platform.adapters.store import LandingStore, Manifest, ManifestEntry
from weather_platform.adapters.warehouse import connect
from weather_platform.domain.ghcnd import PARSER_VERSION
from weather_platform.pipeline import ingest as ingest_module
from weather_platform.pipeline.ingest import FileOutcome, IngestError, report
from weather_platform.pipeline.ingest import run as run_stage

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
LATER = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

OBS_V1 = (
    "\n".join(
        [
            "CAN06158731,20261201,TMAX,56,,,C,",
            "CAN06158731,20261201,TMIN,-12,,,C,",
            "CAN06158731,20261202,TMAX,43,,,C,1200",
        ]
    )
    + "\n"
)

OBS_V2 = (
    "\n".join(
        [
            "CAN06158731,20261201,TMAX,57,,,C,",
            "CAN06158731,20261201,TMIN,-12,,,C,",
            "CAN06158731,20261202,TMAX,43,,,C,",
            "CAN06158731,20261202,TMIN,5,,,C,",
        ]
    )
    + "\n"
)

OBS_WITH_ISSUES = (
    "\n".join(
        [
            "CAN06158731,20261201,TMAX,56,,,C,",
            "garbage",
            "CAN06158731,20261201,TMAX,56,,,C,",
            "CAN06158731,20261202,TMIN,-5,,,C,",
        ]
    )
    + "\n"
)

STATIONS_V1 = "ACW00011604  17.1167  -61.7833   10.1    ST JOHNS COOLIDGE FLD".ljust(85) + "\n"
STATIONS_V2 = "ACW00011604  17.1167  -61.7833   10.1    ST JOHNS COOLIDGE FLD TWO".ljust(85) + "\n"


def add_observation(store, station_id, filename, text):
    stored = store.put_observation(station_id, filename, [gzip.compress(text.encode())])
    return ManifestEntry(
        kind="observation",
        logical_name=station_id,
        url=f"https://example.test/{filename}",
        relative_path=stored.relative_path,
        sha256=stored.sha256,
        size=stored.size,
        status="downloaded",
    )


def add_reference(store, name, text):
    stored = store.put_reference(name, [text.encode()])
    return ManifestEntry(
        kind="reference",
        logical_name=name,
        url=f"https://example.test/{name}",
        relative_path=stored.relative_path,
        sha256=stored.sha256,
        size=stored.size,
        status="downloaded",
    )


def write_run(store, run_id, entries, errors=()):
    manifest = Manifest(
        run_id=run_id,
        fetched_at="2026-12-09T12:00:00Z",
        window_start="2025-01-01",
        window_end="2026-12-06",
        base_url="https://example.test",
        files=list(entries),
        errors=list(errors),
    )
    store.write_manifest(manifest)
    return store.manifest_path(run_id)


def query(warehouse: Path, sql: str):
    conn = duckdb.connect(str(warehouse))
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def ingest(*, store, warehouse, manifest_path, now=None):
    """Run the stage against a warehouse file, the way the CLI does."""
    conn = connect(warehouse)
    try:
        return run_stage(conn, store, manifest_path, now=now)
    finally:
        conn.close()


def test_ingest_is_idempotent_and_appends_new_versions(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_module, "BATCH_SIZE", 2)
    store = LandingStore(tmp_path / "landing")
    warehouse = tmp_path / "weather.duckdb"
    entry = add_observation(store, "CA006158731", "CAN06158731.csv.gz", OBS_V1)
    manifest = write_run(
        store,
        "run-1",
        [entry, add_reference(store, "ghcnd-countries.txt", "CA Canada\n")],
    )

    outcomes = ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=NOW)

    assert [(o.status, o.rows, o.issues) for o in outcomes] == [("loaded", 3, 0), ("loaded", 1, 0)]
    assert query(warehouse, "SELECT count(*) FROM raw.observations") == [(3,)]
    assert query(
        warehouse,
        "SELECT value, sflag, obs_time FROM raw.observations ORDER BY date, element",
    ) == [(56, "C", ""), (-12, "C", ""), (43, "C", "1200")]
    assert query(warehouse, "SELECT station_id, max_date FROM raw.station_watermark") == [
        ("CA006158731", date(2026, 12, 2))
    ]
    assert query(warehouse, "SELECT count(*) FROM raw.ingest_ledger") == [(2,)]

    (store.root / entry.relative_path).unlink()
    again = ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=LATER)
    assert [o.status for o in again] == ["skipped", "skipped"]

    version = add_observation(store, "CA006158731", "CAN06158731.csv.gz", OBS_V2)
    manifest = write_run(store, "run-2", [version])
    outcomes = ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=LATER)

    assert outcomes[0].status == "loaded"
    assert query(warehouse, "SELECT count(*) FROM raw.observations") == [(7,)]
    assert query(
        warehouse,
        "SELECT value FROM raw.observations"
        " WHERE date = DATE '2026-12-01' AND element = 'TMAX' ORDER BY value",
    ) == [(56,), (57,)]
    assert query(warehouse, "SELECT count(DISTINCT file_sha256) FROM raw.observations") == [(2,)]
    assert query(warehouse, "SELECT max_date FROM raw.station_watermark") == [(date(2026, 12, 2),)]


def test_bad_files_fail_without_leaving_partial_rows(tmp_path, monkeypatch):
    store = LandingStore(tmp_path / "landing")
    warehouse = tmp_path / "weather.duckdb"

    entry = add_observation(store, "CA006158731", "CAN06158731.csv.gz", OBS_V1)
    manifest = write_run(store, "run-1", [entry])
    (store.root / entry.relative_path).write_bytes(gzip.compress(b"tampered"))
    with pytest.raises(IngestError, match="sha256 mismatch"):
        ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=NOW)
    assert query(warehouse, "SELECT count(*) FROM raw.observations") == [(0,)]
    (store.root / entry.relative_path).write_bytes(gzip.compress(OBS_V1.encode()))

    stored = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"not gzip"])
    unreadable = ManifestEntry(
        kind="observation",
        logical_name="CA006158731",
        url="https://example.test/x",
        relative_path=stored.relative_path,
        sha256=stored.sha256,
        size=stored.size,
        status="downloaded",
    )
    manifest = write_run(store, "run-2", [unreadable])
    with pytest.raises(IngestError, match="cannot decode"):
        ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=NOW)

    manifest = write_run(
        store,
        "run-3",
        [add_observation(store, "CA006158731", "CAN06158731.csv.gz", "garbage\n")],
    )
    with pytest.raises(IngestError, match="no valid observation rows"):
        ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=NOW)
    assert query(warehouse, "SELECT count(*) FROM raw.observations") == [(0,)]
    assert query(warehouse, "SELECT count(*) FROM quality.issues") == [(0,)]

    good = add_observation(store, "CA006158731", "CAN06158731.csv.gz", OBS_V1)
    wrong_station = add_observation(store, "CA007025251", "CAN07025251.csv.gz", OBS_V1)
    manifest = write_run(store, "run-4", [good, wrong_station])
    with pytest.raises(IngestError) as excinfo:
        ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=NOW)
    assert [o.status for o in excinfo.value.outcomes] == ["loaded", "failed"]
    assert query(warehouse, "SELECT DISTINCT station_id FROM raw.observations") == [
        ("CA006158731",)
    ]
    assert query(warehouse, "SELECT logical_name FROM raw.ingest_ledger") == [("CA006158731",)]

    refused = tmp_path / "refused.duckdb"
    manifest = write_run(store, "run-5", [], errors=["CA006158731: boom"])
    with pytest.raises(IngestError, match="fetch failure"):
        ingest(store=store, warehouse=refused, manifest_path=manifest, now=NOW)
    assert query(refused, "SELECT count(*) FROM raw.ingest_ledger") == [(0,)]

    rollback_store = LandingStore(tmp_path / "rollback")
    rollback = tmp_path / "rollback.duckdb"
    manifest = write_run(
        rollback_store,
        "run-6",
        [add_observation(rollback_store, "CA006158731", "CAN06158731.csv.gz", OBS_WITH_ISSUES)],
    )

    def boom(*args, **kwargs):
        raise duckdb.Error("boom")

    monkeypatch.setattr(ingest_module, "_insert_ledger", boom)
    with pytest.raises(IngestError, match="boom"):
        ingest(store=rollback_store, warehouse=rollback, manifest_path=manifest, now=NOW)

    assert query(rollback, "SELECT count(*) FROM raw.observations") == [(0,)]
    assert query(rollback, "SELECT count(*) FROM quality.issues") == [(0,)]
    assert query(rollback, "SELECT count(*) FROM raw.station_watermark") == [(0,)]
    assert query(rollback, "SELECT count(*) FROM raw.ingest_ledger") == [(0,)]


def test_ledger_versions_references_issues_and_reporting(tmp_path, monkeypatch):
    store = LandingStore(tmp_path / "landing")
    warehouse = tmp_path / "weather.duckdb"
    entry = add_observation(store, "CA006158731", "CAN06158731.csv.gz", OBS_V1)
    manifest = write_run(store, "run-1", [entry])
    ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=NOW)

    conn = duckdb.connect(str(warehouse))
    conn.execute("DELETE FROM raw.ingest_ledger WHERE logical_name = ?", ["CA006158731"])
    conn.execute(
        "INSERT INTO raw.ingest_ledger VALUES (?, ?, 0, 0, 0, 'older', NULL)",
        ["CA006158731", entry.sha256],
    )
    conn.close()

    outcomes = ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=LATER)

    assert outcomes[0].status == "loaded"
    assert query(warehouse, "SELECT count(*) FROM raw.observations") == [(6,)]
    assert query(
        warehouse, "SELECT parser_version FROM raw.ingest_ledger ORDER BY parser_version"
    ) == [(0,), (PARSER_VERSION,)]

    readme = add_reference(store, "readme.txt", "docs")
    stations_v1 = add_reference(store, "ghcnd-stations.txt", STATIONS_V1)
    manifest = write_run(store, "run-2", [readme, stations_v1])
    outcomes = ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=LATER)
    assert [(o.logical_name, o.status) for o in outcomes] == [
        ("readme.txt", "ignored"),
        ("ghcnd-stations.txt", "loaded"),
    ]

    stations_v2 = add_reference(store, "ghcnd-stations.txt", STATIONS_V2)
    manifest = write_run(store, "run-3", [stations_v2])
    ingest(store=store, warehouse=warehouse, manifest_path=manifest, now=LATER)

    assert query(warehouse, "SELECT count(*) FROM raw.stations") == [(2,)]
    assert query(warehouse, "SELECT DISTINCT name FROM raw.stations ORDER BY name") == [
        ("ST JOHNS COOLIDGE FLD",),
        ("ST JOHNS COOLIDGE FLD TWO",),
    ]

    monkeypatch.setattr(ingest_module, "BATCH_SIZE", 1)
    issue_store = LandingStore(tmp_path / "issues")
    issue_warehouse = tmp_path / "issues.duckdb"
    manifest = write_run(
        issue_store,
        "run-4",
        [add_observation(issue_store, "CA006158731", "CAN06158731.csv.gz", OBS_WITH_ISSUES)],
    )
    outcomes = ingest(store=issue_store, warehouse=issue_warehouse, manifest_path=manifest, now=NOW)

    assert (outcomes[0].status, outcomes[0].rows, outcomes[0].issues) == ("loaded", 2, 2)
    assert query(
        issue_warehouse, "SELECT line_number, rule FROM quality.issues ORDER BY line_number"
    ) == [(2, "malformed_line"), (3, "duplicate")]

    assert report(
        [
            FileOutcome("CA006158731", "loaded", rows=3, issues=0),
            FileOutcome("CA007025251", "skipped"),
            FileOutcome("readme.txt", "ignored"),
            FileOutcome("bad.txt", "failed", error="boom"),
        ]
    ) == [
        "loaded   CA006158731 (3 rows, 0 issues)",
        "skipped  CA007025251",
        "ignored  readme.txt",
        "failed   bad.txt: boom",
        "ingested 4 files: 1 loaded, 1 skipped, 1 ignored, 1 failed",
    ]

    with pytest.raises(IngestError, match="manifest not found"):
        ingest(
            store=store,
            warehouse=tmp_path / "missing.duckdb",
            manifest_path=store.manifest_path("missing"),
            now=NOW,
        )


def test_a_manifest_without_a_run_id_fails(tmp_path):
    store = LandingStore(tmp_path / "landing")
    manifest = write_run(store, "run-1", [])
    data = json.loads(manifest.read_text())
    data.pop("run_id")
    manifest.write_text(json.dumps(data))

    with pytest.raises(IngestError, match="run_id"):
        ingest(store=store, warehouse=tmp_path / "weather.duckdb", manifest_path=manifest)
