from __future__ import annotations

import argparse
import os
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from .config import PipelineConfig, load_config
from .fetch import FetchError, HttpClient, HttpResponse, SourceClient
from .landing import FileState, Kind, LandingStore, Manifest, ManifestEntry, StoredFile

TRANSFERRED = frozenset({"downloaded", "reused"})
STATUSES = ("downloaded", "reused", "unchanged", "failed")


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


def _timestamp(now: datetime) -> str:
    return now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _validators(previous: FileState | None, store: LandingStore, force: bool) -> dict[str, str]:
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


def land(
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
        previous = state.get(job.logical_name)
        try:
            response = client.get(job.url, headers=_validators(previous, store, force))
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
                    status = "unchanged"
                else:
                    chunks = response.iter_content(chunk_size=65536)
                    stored = (
                        store.put_observation(job.logical_name, job.filename, chunks)
                        if job.kind == "observation"
                        else store.put_reference(job.filename, chunks)
                    )
                    status = "reused" if stored.reused else "downloaded"
            finally:
                response.close()
        except FetchError as exc:
            entries.append(
                ManifestEntry(
                    kind=job.kind,
                    logical_name=job.logical_name,
                    url=job.url,
                    relative_path="",
                    sha256="",
                    size=0,
                    status="failed",
                    error=str(exc),
                )
            )
            errors.append(f"{job.logical_name}: {exc}")
            continue

        entries.append(
            ManifestEntry(
                kind=job.kind,
                logical_name=job.logical_name,
                url=job.url,
                relative_path=stored.relative_path,
                sha256=stored.sha256,
                size=stored.size,
                status=status,
            )
        )
        if status == "unchanged":
            updated[job.logical_name] = {**previous, "checked_at": _timestamp(now)}
        else:
            updated[job.logical_name] = _state_entry(response, stored, now)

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


def _report(manifest: Manifest) -> list[str]:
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Fetch GHCN-Daily source files into the landing zone."
    )
    parser.add_argument(
        "--config",
        default=os.environ.get("WEATHER_CONFIG", "/app/config/pipeline.yml"),
    )
    parser.add_argument("--landing-root", default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--force", action="store_true", help="ignore cached validators and re-download"
    )
    args = parser.parse_args(argv)

    config = load_config(args.config)
    store = LandingStore(args.landing_root or config.landing.root)
    client = SourceClient(
        timeout=config.source.timeout_seconds,
        attempts=config.source.attempts,
        backoff_seconds=config.source.backoff_seconds,
    )
    run_id = args.run_id or f"local__{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"

    try:
        manifest = land(config, client=client, store=store, run_id=run_id, force=args.force)
    except LandingError as exc:
        for line in _report(exc.manifest):
            print(line)
        for error in exc.manifest.errors:
            print(f"error: {error}", file=sys.stderr)
        return 1
    finally:
        client.close()

    for line in _report(manifest):
        print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
