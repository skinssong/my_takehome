from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, TypedDict

Kind = Literal["observation", "reference"]

STATE_VERSION = 1


class FileState(TypedDict):
    etag: str
    last_modified: str
    sha256: str
    relative_path: str
    size: int
    checked_at: str


@dataclass(frozen=True)
class StoredFile:
    relative_path: str
    sha256: str
    size: int
    reused: bool


@dataclass(frozen=True)
class ManifestEntry:
    kind: Kind
    logical_name: str
    url: str
    relative_path: str
    sha256: str
    size: int
    status: str
    error: str | None = None


@dataclass(frozen=True)
class Manifest:
    run_id: str
    fetched_at: str
    window_start: str
    window_end: str
    base_url: str
    files: list[ManifestEntry]
    errors: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "fetched_at": self.fetched_at,
            "window": {"start": self.window_start, "end": self.window_end},
            "base_url": self.base_url,
            "files": [
                {
                    "kind": entry.kind,
                    "logical_name": entry.logical_name,
                    "url": entry.url,
                    "relative_path": entry.relative_path,
                    "sha256": entry.sha256,
                    "size": entry.size,
                    "status": entry.status,
                    **({"error": entry.error} if entry.error else {}),
                }
                for entry in self.files
            ],
            "errors": list(self.errors),
        }


def safe_run_id(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", run_id)


class LandingStore:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.tmp_dir = self.root / ".tmp"
        self.state_path = self.root / "state.json"

    def _stage(self, chunks: Iterable[bytes]) -> tuple[Path, str, int]:
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=self.tmp_dir, suffix=".part")
        digest = hashlib.sha256()
        size = 0
        try:
            with os.fdopen(fd, "wb") as handle:
                for chunk in chunks:
                    if not chunk:
                        continue
                    handle.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
        except BaseException:
            Path(name).unlink(missing_ok=True)
            raise
        return Path(name), digest.hexdigest(), size

    def _commit(self, staged: Path, final: Path) -> bool:
        final.parent.mkdir(parents=True, exist_ok=True)
        if final.exists():
            staged.unlink(missing_ok=True)
            return True
        os.replace(staged, final)
        return False

    def put_observation(
        self, station_id: str, filename: str, chunks: Iterable[bytes]
    ) -> StoredFile:
        staged, digest, size = self._stage(chunks)
        suffix = "".join(Path(filename).suffixes)
        final = self.root / "observations" / station_id / f"{digest}{suffix}"
        reused = self._commit(staged, final)
        return StoredFile(
            relative_path=final.relative_to(self.root).as_posix(),
            sha256=digest,
            size=size,
            reused=reused,
        )

    def put_reference(self, filename: str, chunks: Iterable[bytes]) -> StoredFile:
        staged, digest, size = self._stage(chunks)
        final = self.root / "reference" / digest / Path(filename).name
        reused = self._commit(staged, final)
        return StoredFile(
            relative_path=final.relative_to(self.root).as_posix(),
            sha256=digest,
            size=size,
            reused=reused,
        )

    def read_state(self) -> dict[str, FileState]:
        if not self.state_path.exists():
            return {}
        raw: dict[str, Any] = json.loads(self.state_path.read_text())
        return raw.get("files", {})

    def write_state(self, state: dict[str, FileState]) -> str:
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=self.tmp_dir, suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump({"version": STATE_VERSION, "files": state}, handle, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(name, self.state_path)
        return self.state_path.relative_to(self.root).as_posix()

    def manifest_path(self, run_id: str) -> Path:
        return self.root / "manifests" / f"{safe_run_id(run_id)}.json"

    def write_manifest(self, manifest: Manifest) -> str:
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=self.tmp_dir, suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(manifest.to_dict(), handle, indent=2, sort_keys=True)
            handle.write("\n")

        final = self.manifest_path(manifest.run_id)
        final.parent.mkdir(parents=True, exist_ok=True)
        os.replace(name, final)
        return final.relative_to(self.root).as_posix()
