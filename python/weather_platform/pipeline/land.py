"""The land stage: fetch source files conditionally into the landing store."""

from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from weather_platform.adapters.config import PipelineConfig
from weather_platform.adapters.fetch import FetchError, HttpClient, HttpResponse
from weather_platform.adapters.store import (
    FileState,
    Kind,
    LandingStore,
    Manifest,
    ManifestEntry,
    StoredFile,
)

TRANSFERRED = frozenset({"downloaded", "reused"})
STATUSES = ("downloaded", "reused", "unchanged", "failed")
CHUNK_SIZE = 65536


class LandingError(RuntimeError):
    def __init__(self, manifest: Manifest) -> None:
        self.manifest = manifest
        super().__init__(f"{len(manifest.errors)} file(s) failed: " + "; ".join(manifest.errors))


@dataclass(frozen=True)
class FetchJob:
    kind: Kind
    logical_name: str
    filename: str
    url: str


def build_jobs(config: PipelineConfig) -> list[FetchJob]:
    jobs: list[FetchJob] = []
    for target in config.targets:
        url = config.source.station_url(target.station_id)
        jobs.append(FetchJob("observation", target.station_id, Path(url).name, url))
    for name in config.source.reference_files:
        url = config.source.reference_url(name)
        jobs.append(FetchJob("reference", name, Path(name).name, url))
    return jobs


def run(
    config: PipelineConfig,
    *,
    client: HttpClient,
    store: LandingStore,
    run_id: str,
    now: datetime | None = None,
    force: bool = False,
) -> Manifest:
    now = now or datetime.now(UTC)
    state = store.read_state()
    updated = dict(state)
    entries: list[ManifestEntry] = []
    errors: list[str] = []

    for job in build_jobs(config):
        entry, fresh_state = fetch_one(
            job,
            client=client,
            store=store,
            previous=state.get(job.logical_name),
            force=force,
            now=now,
        )
        entries.append(entry)
        if fresh_state is not None:
            updated[job.logical_name] = fresh_state
        if entry.error:
            errors.append(f"{job.logical_name}: {entry.error}")

    store.write_state(updated)
    manifest = Manifest(
        run_id=run_id,
        fetched_at=_timestamp(now),
        window_start=config.window.start.isoformat(),
        window_end=config.window.end.isoformat(),
        base_url=config.source.base_url,
        files=entries,
        errors=errors,
    )
    store.write_manifest(manifest)

    if errors:
        raise LandingError(manifest)
    return manifest


def fetch_one(
    job: FetchJob,
    *,
    client: HttpClient,
    store: LandingStore,
    previous: FileState | None,
    force: bool,
    now: datetime,
) -> tuple[ManifestEntry, FileState | None]:
    try:
        response = client.get(job.url, headers=_conditional_headers(previous, store, force))
    except FetchError as exc:
        return _entry(job, "failed", error=str(exc)), None

    try:
        if response.status_code == 304:
            if previous is None:
                raise FetchError(job.url, 1, RuntimeError("304 without cached validators"))
            stored = StoredFile(
                relative_path=previous["relative_path"],
                sha256=previous["sha256"],
                size=previous["size"],
                reused=True,
            )
            return _entry(job, "unchanged", stored=stored), {
                **previous,
                "checked_at": _timestamp(now),
            }

        chunks = response.iter_content(chunk_size=CHUNK_SIZE)
        stored = (
            store.put_observation(job.logical_name, job.filename, chunks)
            if job.kind == "observation"
            else store.put_reference(job.filename, chunks)
        )
        status = "reused" if stored.reused else "downloaded"
        return _entry(job, status, stored=stored), _state_entry(response, stored, now)
    except FetchError as exc:
        return _entry(job, "failed", error=str(exc)), None
    finally:
        response.close()


def _entry(
    job: FetchJob,
    status: str,
    *,
    stored: StoredFile | None = None,
    error: str | None = None,
) -> ManifestEntry:
    return ManifestEntry(
        kind=job.kind,
        logical_name=job.logical_name,
        url=job.url,
        relative_path=stored.relative_path if stored else "",
        sha256=stored.sha256 if stored else "",
        size=stored.size if stored else 0,
        status=status,
        error=error,
    )


def _timestamp(now: datetime) -> str:
    return now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _conditional_headers(
    previous: FileState | None, store: LandingStore, force: bool
) -> dict[str, str]:
    if force or previous is None:
        return {}
    if not (store.root / previous["relative_path"]).exists():
        return {}
    if etag := previous.get("etag"):
        return {"If-None-Match": etag}
    if modified := previous.get("last_modified"):
        return {"If-Modified-Since": modified}
    return {}


def _state_entry(response: HttpResponse, stored: StoredFile, now: datetime) -> FileState:
    return FileState(
        etag=response.headers.get("ETag", ""),
        last_modified=response.headers.get("Last-Modified", ""),
        sha256=stored.sha256,
        relative_path=stored.relative_path,
        size=stored.size,
        checked_at=_timestamp(now),
    )


def report(manifest: Manifest) -> list[str]:
    lines = [
        f"{entry.status:<9} {entry.logical_name}"
        + (f" ({entry.size} bytes)" if entry.status in TRANSFERRED else "")
        for entry in manifest.files
    ]
    counts = Counter(entry.status for entry in manifest.files)
    transferred = sum(entry.size for entry in manifest.files if entry.status in TRANSFERRED)
    breakdown = ", ".join(f"{counts[status]} {status}" for status in STATUSES if counts[status])
    lines.append(
        f"landed {len(manifest.files)} files ({transferred} bytes transferred: {breakdown})"
        f" for run {manifest.run_id}"
    )
    return lines
