import textwrap
from datetime import UTC, datetime
from pathlib import Path

import pytest

from weather_platform.config import load_config
from weather_platform.fetch import FetchError
from weather_platform.land import LandingError, _report, build_jobs, land
from weather_platform.landing import LandingStore

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
LATER = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

CONFIG = textwrap.dedent(
    """\
    source:
      base_url: https://example.test/ghcn
      station_path: by_station/{station_id_legacy}.csv.gz
      reference_files:
        - ghcnd-stations.txt
        - ghcnd-inventory.txt
    window:
      start: 2025-01-01
      end: 2026-12-06
    landing:
      root: /tmp/landing
    targets:
      - station_id: CA006158731
        city: Toronto
      - station_id: CA007025251
        city: Montreal
    """
)


class FakeResponse:
    def __init__(self, payload=b"", status_code=200, headers=None):
        self.payload = payload
        self.status_code = status_code
        self.headers = headers or {}
        self.closed = False

    def iter_content(self, chunk_size=1):
        yield self.payload

    def close(self):
        self.closed = True


class StubClient:
    def __init__(self, mapping):
        self.mapping = mapping
        self.calls = []

    def get(self, url, *, headers=None):
        self.calls.append((url, headers))
        outcome = self.mapping[url]
        if isinstance(outcome, BaseException):
            raise outcome
        if isinstance(outcome, FakeResponse):
            return outcome
        return FakeResponse(outcome)


def load(tmp_path: Path):
    path = tmp_path / "pipeline.yml"
    path.write_text(CONFIG)
    return load_config(path)


def full_mapping(config) -> dict:
    return {
        config.source.station_url("CA006158731"): b"toronto-bytes",
        config.source.station_url("CA007025251"): b"montreal-bytes",
        config.source.reference_url("ghcnd-stations.txt"): b"stations-bytes",
        config.source.reference_url("ghcnd-inventory.txt"): b"inventory-bytes",
    }


def validated_mapping(config) -> dict:
    def response(payload, etag):
        return FakeResponse(
            payload,
            headers={"ETag": etag, "Last-Modified": "Wed, 09 Dec 2026 00:37:41 GMT"},
        )

    return {
        config.source.station_url("CA006158731"): response(b"toronto-bytes", '"toronto-1"'),
        config.source.station_url("CA007025251"): response(b"montreal-bytes", '"montreal-1"'),
        config.source.reference_url("ghcnd-stations.txt"): response(
            b"stations-bytes", '"stations-1"'
        ),
        config.source.reference_url("ghcnd-inventory.txt"): response(
            b"inventory-bytes", '"inventory-1"'
        ),
    }


def not_modified_mapping(config) -> dict:
    return {job.url: FakeResponse(status_code=304) for job in build_jobs(config)}


def call_headers(client) -> dict:
    return {url: headers for url, headers in client.calls}


def test_build_jobs_uses_legacy_names_and_reference_order(tmp_path):
    config = load(tmp_path)

    jobs = build_jobs(config)

    assert [job.kind for job in jobs] == [
        "observation",
        "observation",
        "reference",
        "reference",
    ]
    assert jobs[0].logical_name == "CA006158731"
    assert jobs[0].filename == "CAN06158731.csv.gz"
    assert jobs[0].url.endswith("/by_station/CAN06158731.csv.gz")
    assert jobs[2].logical_name == "ghcnd-stations.txt"
    assert jobs[2].filename == "ghcnd-stations.txt"


def test_land_fetches_everything_and_writes_a_manifest(tmp_path):
    config = load(tmp_path)
    mapping = full_mapping(config)
    client = StubClient(mapping)
    store = LandingStore(tmp_path)

    manifest = land(config, client=client, store=store, run_id="run-1", now=NOW)

    assert len(manifest.files) == 4
    assert all(entry.status == "downloaded" for entry in manifest.files)
    assert manifest.files[0].relative_path.startswith("observations/CA006158731/")
    assert manifest.files[0].url.endswith("/by_station/CAN06158731.csv.gz")
    assert manifest.files[2].kind == "reference"
    assert {url for url, _ in client.calls} == set(mapping)
    assert manifest.fetched_at == "2026-12-09T12:00:00Z"
    assert manifest.errors == []
    assert (tmp_path / "manifests/run-1.json").exists()
    assert set(store.read_state()) == {
        "CA006158731",
        "CA007025251",
        "ghcnd-stations.txt",
        "ghcnd-inventory.txt",
    }
    assert (tmp_path / manifest.files[0].relative_path).read_bytes() == b"toronto-bytes"


def test_a_second_run_reuses_the_same_files(tmp_path):
    config = load(tmp_path)
    mapping = full_mapping(config)
    store = LandingStore(tmp_path)

    first = land(
        config,
        client=StubClient(mapping),
        store=store,
        run_id="run-1",
        now=NOW,
    )
    second = land(
        config,
        client=StubClient(mapping),
        store=store,
        run_id="run-2",
        now=NOW,
    )

    assert [entry.status for entry in second.files] == ["reused"] * 4
    assert [entry.relative_path for entry in second.files] == [
        entry.relative_path for entry in first.files
    ]


def test_second_run_sends_validators_and_marks_unchanged(tmp_path):
    config = load(tmp_path)
    store = LandingStore(tmp_path)
    land(config, client=StubClient(validated_mapping(config)), store=store, run_id="run-1", now=NOW)

    client = StubClient(not_modified_mapping(config))
    manifest = land(config, client=client, store=store, run_id="run-2", now=LATER)

    assert [entry.status for entry in manifest.files] == ["unchanged"] * 4
    assert call_headers(client)[config.source.station_url("CA006158731")] == {
        "If-None-Match": '"toronto-1"'
    }
    state = store.read_state()
    assert state["CA006158731"]["etag"] == '"toronto-1"'
    assert state["CA006158731"]["checked_at"] == "2026-12-10T12:00:00Z"
    assert len(list((tmp_path / "observations/CA006158731").iterdir())) == 1


def test_missing_landed_file_skips_validators(tmp_path):
    config = load(tmp_path)
    store = LandingStore(tmp_path)
    first = land(
        config, client=StubClient(validated_mapping(config)), store=store, run_id="run-1", now=NOW
    )
    (tmp_path / first.files[0].relative_path).unlink()

    client = StubClient(
        {
            **not_modified_mapping(config),
            config.source.station_url("CA006158731"): FakeResponse(b"toronto-bytes"),
        }
    )
    manifest = land(config, client=client, store=store, run_id="run-2", now=LATER)

    assert call_headers(client)[config.source.station_url("CA006158731")] == {}
    assert [entry.status for entry in manifest.files] == [
        "downloaded",
        "unchanged",
        "unchanged",
        "unchanged",
    ]
    assert (tmp_path / manifest.files[0].relative_path).read_bytes() == b"toronto-bytes"
    assert _report(manifest)[-1] == (
        "landed 4 files (13 bytes transferred: 1 downloaded, 3 unchanged) for run run-2"
    )


def test_force_ignores_validators(tmp_path):
    config = load(tmp_path)
    store = LandingStore(tmp_path)
    land(config, client=StubClient(validated_mapping(config)), store=store, run_id="run-1", now=NOW)

    client = StubClient(full_mapping(config))
    manifest = land(config, client=client, store=store, run_id="run-2", now=LATER, force=True)

    assert all(headers == {} for headers in call_headers(client).values())
    assert [entry.status for entry in manifest.files] == ["reused"] * 4


def test_a_failed_file_is_recorded_and_successful_state_is_kept(tmp_path):
    config = load(tmp_path)
    mapping = validated_mapping(config)
    failed_url = config.source.station_url("CA006158731")
    mapping[failed_url] = FetchError(failed_url, 3, RuntimeError("boom"))
    client = StubClient(mapping)
    store = LandingStore(tmp_path)

    with pytest.raises(LandingError) as excinfo:
        land(config, client=client, store=store, run_id="run-1", now=NOW)

    manifest = excinfo.value.manifest
    failed = [entry for entry in manifest.files if entry.status == "failed"]
    assert len(failed) == 1
    assert failed[0].logical_name == "CA006158731"
    assert "boom" in failed[0].error
    assert len(manifest.errors) == 1
    assert len(client.calls) == 4
    assert (tmp_path / "manifests/run-1.json").exists()
    assert set(store.read_state()) == {"CA007025251", "ghcnd-stations.txt", "ghcnd-inventory.txt"}


def test_report_names_downloaded_files_and_transferred_bytes(tmp_path):
    config = load(tmp_path)
    manifest = land(
        config,
        client=StubClient(full_mapping(config)),
        store=LandingStore(tmp_path),
        run_id="run-1",
        now=NOW,
    )

    lines = _report(manifest)

    transferred = sum(entry.size for entry in manifest.files)
    assert lines[0] == f"downloaded CA006158731 ({manifest.files[0].size} bytes)"
    assert lines[-1] == (
        f"landed 4 files ({transferred} bytes transferred: 4 downloaded) for run run-1"
    )


def test_report_marks_unchanged_files_without_bytes(tmp_path):
    config = load(tmp_path)
    store = LandingStore(tmp_path)
    land(config, client=StubClient(validated_mapping(config)), store=store, run_id="run-1", now=NOW)

    manifest = land(
        config,
        client=StubClient(not_modified_mapping(config)),
        store=store,
        run_id="run-2",
        now=LATER,
    )

    lines = _report(manifest)

    assert lines[0] == "unchanged CA006158731"
    assert lines[-1] == "landed 4 files (0 bytes transferred: 4 unchanged) for run run-2"
