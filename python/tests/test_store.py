import hashlib
import json

from weather_platform.adapters.store import LandingStore, Manifest, ManifestEntry


def test_the_store_is_content_addressed_and_round_trips_state_and_manifests(tmp_path):
    store = LandingStore(tmp_path)

    stored = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"abc", b"def"])

    digest = hashlib.sha256(b"abcdef").hexdigest()
    assert stored.sha256 == digest
    assert stored.size == 6
    assert stored.reused is False
    assert stored.relative_path == f"observations/CA006158731/{digest}.csv.gz"
    assert (tmp_path / stored.relative_path).read_bytes() == b"abcdef"

    same = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"abc", b"def"])
    other = store.put_observation("CA006158731", "CAN06158731.csv.gz", [b"other"])
    assert same.reused is True
    assert same.relative_path == stored.relative_path
    assert other.reused is False
    assert other.relative_path != stored.relative_path

    reference = store.put_reference("ghcnd-stations.txt", [b"stations"])
    reference_digest = hashlib.sha256(b"stations").hexdigest()
    assert reference.relative_path == f"reference/{reference_digest}/ghcnd-stations.txt"
    assert (tmp_path / reference.relative_path).read_bytes() == b"stations"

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

    unsafe = Manifest(
        run_id="manual__2026-12-09T07:00:00+00:00",
        fetched_at="2026-12-09T12:00:00Z",
        window_start="2025-01-01",
        window_end="2026-12-06",
        base_url="https://example.test",
        files=[],
        errors=[],
    )
    assert store.write_manifest(unsafe) == "manifests/manual__2026-12-09T07_00_00_00_00.json"

    assert store.read_state() == {}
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
    raw = json.loads((tmp_path / "state.json").read_text())
    assert raw["version"] == 1
    assert raw["files"] == state

    assert list(store.tmp_dir.iterdir()) == []
