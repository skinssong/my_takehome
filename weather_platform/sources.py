"""Download GHCN-Daily files with an ordered endpoint fallback.

The NCEI host is the documented source. In environments where its TLS
handshake is intercepted or reset, the same public files are served from
NOAA's S3 mirror; endpoints are declared in config/pipeline.yml and tried in
order. Downloads are cached on disk so a rerun is free.
"""

from __future__ import annotations

import os
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

from .config import METADATA_FILES, PipelineConfig

USER_AGENT = "weather-platform/0.1 (GHCN-Daily take-home ingest)"


class DownloadError(RuntimeError):
    pass


def _fetch(url: str, destination: Path, timeout_seconds: int) -> None:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    destination.parent.mkdir(parents=True, exist_ok=True)
    handle, tmp_name = tempfile.mkstemp(
        dir=destination.parent, prefix=destination.name + ".", suffix=".part"
    )
    os.close(handle)
    tmp_path = Path(tmp_name)
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            with tmp_path.open("wb") as out:
                while True:
                    chunk = response.read(1 << 16)
                    if not chunk:
                        break
                    out.write(chunk)
        if tmp_path.stat().st_size == 0:
            raise DownloadError(f"{url} returned an empty body")
        tmp_path.replace(destination)
    finally:
        tmp_path.unlink(missing_ok=True)


def fetch(
    config: PipelineConfig,
    *,
    url_for,
    destination: Path,
    force: bool = False,
    label: str,
) -> Path:
    """Download to `destination`, trying each endpoint until one succeeds."""
    if destination.exists() and destination.stat().st_size > 0 and not force:
        print(f"  cached  {label} -> {destination.relative_to(config.raw_dir.parent.parent)}")
        return destination

    failures: list[str] = []
    for endpoint in config.endpoints:
        url = url_for(endpoint)
        try:
            _fetch(url, destination, endpoint.timeout_seconds)
        except (urllib.error.URLError, TimeoutError, OSError, DownloadError) as exc:
            failures.append(f"{endpoint.name}: {type(exc).__name__}: {exc}")
            continue
        size = destination.stat().st_size
        print(f"  {endpoint.name:<5} {label} -> {destination.name} ({size:,} bytes)")
        return destination

    detail = "\n  ".join(failures)
    raise DownloadError(f"could not download {label} from any endpoint:\n  {detail}")


def fetch_station_file(config: PipelineConfig, station_id: str, force: bool = False) -> Path:
    destination = config.station_dir / f"{station_id}.csv.gz"
    return fetch(
        config,
        url_for=lambda endpoint: endpoint.station_url(station_id),
        destination=destination,
        force=force,
        label=f"station {station_id}",
    )


def fetch_metadata_files(config: PipelineConfig, force: bool = False) -> dict[str, Path]:
    return {
        name: fetch(
            config,
            url_for=lambda endpoint, name=name: endpoint.metadata_url(name),
            destination=config.metadata_dir / name,
            force=force,
            label=f"metadata {name}",
        )
        for name in METADATA_FILES
    }
