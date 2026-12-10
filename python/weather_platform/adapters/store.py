import hashlib
import json
import os
import re
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Self, TypedDict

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

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        window = data.get("window") or {}
        return cls(
            run_id=data["run_id"],
            fetched_at=data.get("fetched_at", ""),
            window_start=window.get("start", ""),
            window_end=window.get("end", ""),
            base_url=data.get("base_url", ""),
            files=[ManifestEntry(**entry) for entry in data.get("files", [])],
            errors=list(data.get("errors") or []),
        )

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


def write_text(path: str | Path, text: str) -> None:
    """Replace ``path`` with ``text`` in one step so readers never see a partial file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, suffix=".part")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def _json_text(payload: Any) -> str:
    return json.dumps(payload, indent=2, sort_keys=True) + "\n"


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

    def _relative(self, path: Path) -> str:
        return path.relative_to(self.root).as_posix()

    def put_observation(
        self, station_id: str, filename: str, chunks: Iterable[bytes]
    ) -> StoredFile:
        staged, digest, size = self._stage(chunks)
        suffix = "".join(Path(filename).suffixes)
        final = self.root / "observations" / station_id / f"{digest}{suffix}"
        reused = self._commit(staged, final)
        return StoredFile(
            relative_path=self._relative(final),
            sha256=digest,
            size=size,
            reused=reused,
        )

    def put_reference(self, filename: str, chunks: Iterable[bytes]) -> StoredFile:
        staged, digest, size = self._stage(chunks)
        final = self.root / "reference" / digest / Path(filename).name
        reused = self._commit(staged, final)
        return StoredFile(
            relative_path=self._relative(final),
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
        write_text(self.state_path, _json_text({"version": STATE_VERSION, "files": state}))
        return self._relative(self.state_path)

    def manifest_path(self, run_id: str) -> Path:
        return self.root / "manifests" / f"{safe_run_id(run_id)}.json"

    def write_manifest(self, manifest: Manifest) -> str:
        final = self.manifest_path(manifest.run_id)
        write_text(final, _json_text(manifest.to_dict()))
        return self._relative(final)
