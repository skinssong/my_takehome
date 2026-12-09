import hashlib
import json

from weather_platform.landing import LandingStore, Manifest, ManifestEntry


def test_put_observation_is_content_addressed(tmp_path):
    store = LandingStore(tmp_path)

    stored = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"abc", b"def"])

    digest = hashlib.sha256(b"abcdef").hexdigest()
    assert stored.sha256 == digest
    assert stored.size == 6
    assert stored.reused is False
    assert stored.relative_path == f"observations/CA006158731/{digest}.csv.gz"
    assert (tmp_path / stored.relative_path).read_bytes() == b"abcdef"
    assert list(store.tmp_dir.iterdir()) == []


def test_put_observation_reuses_existing_content(tmp_path):
    store = LandingStore(tmp_path)

    first = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"same"])
    second = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"same"])

    assert second.reused is True
    assert second.relative_path == first.relative_path
    assert len(list((tmp_path / "observations").rglob("*.csv.gz"))) == 1


def test_put_observation_distinguishes_content(tmp_path):
    store = LandingStore(tmp_path)

    first = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"one"])
    second = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"two"])

    assert first.relative_path != second.relative_path
    assert first.reused is False
    assert second.reused is False


def test_put_reference_keeps_the_file_name(tmp_path):
    store = LandingStore(tmp_path)

    stored = store.put_reference("ghcnd-stations.txt", [b"stations"])

    digest = hashlib.sha256(b"stations").hexdigest()
    assert stored.relative_path == f"reference/{digest}/ghcnd-stations.txt"
    assert (tmp_path / stored.relative_path).read_bytes() == b"stations"


def test_manifest_is_written_and_json_round_trips(tmp_path):
    store = LandingStore(tmp_path)
    entry = ManifestEntry(
        kind="observation",
        logical_name="CA006158731",
        url="https://example.test/CAN06158731.csv.gz",
        relative_path="observations/CA006158731/abc.csv.gz",
        sha256="a" * 64,
        size=3,
        status="downloaded",
    )
    manifest = Manifest(
        run_id="run-1",
        fetched_at="2026-12-09T12:00:00Z",
        window_start="2025-01-01",
        window_end="2026-12-06",
        base_url="https://example.test",
        files=[entry],
        errors=[],
    )

    relative_path = store.write_manifest(manifest)

    assert relative_path == "manifests/run-1.json"
    data = json.loads((tmp_path / relative_path).read_text())
    assert data["run_id"] == "run-1"
    assert data["window"] == {"start": "2025-01-01", "end": "2026-12-06"}
    assert data["files"][0]["sha256"] == "a" * 64
    assert list(store.tmp_dir.iterdir()) == []


def test_manifest_run_id_is_made_path_safe(tmp_path):
    store = LandingStore(tmp_path)
    manifest = Manifest(
        run_id="manual__2026-12-09T07:00:00+00:00",
        fetched_at="2026-12-09T12:00:00Z",
        window_start="2025-01-01",
        window_end="2026-12-06",
        base_url="https://example.test",
        files=[],
        errors=[],
    )

    relative_path = store.write_manifest(manifest)

    assert relative_path == "manifests/manual__2026-12-09T07_00_00_00_00.json"
    data = json.loads((tmp_path / relative_path).read_text())
    assert data["run_id"] == "manual__2026-12-09T07:00:00+00:00"


def test_read_state_defaults_to_empty(tmp_path):
    assert LandingStore(tmp_path).read_state() == {}


def test_state_round_trips_with_version(tmp_path):
    store = LandingStore(tmp_path)
    state = {
        "CA006158731": {
            "etag": '"abc"',
            "last_modified": "Wed, 09 Dec 2026 00:37:41 GMT",
            "sha256": "a" * 64,
            "relative_path": "observations/CA006158731/abc.csv.gz",
            "size": 3,
            "checked_at": "2026-12-09T12:00:00Z",
        }
    }

    assert store.write_state(state) == "state.json"
    assert store.read_state() == state
    data = json.loads((tmp_path / "state.json").read_text())
    assert data["version"] == 1
    assert data["files"] == state
    assert list(store.tmp_dir.iterdir()) == []
