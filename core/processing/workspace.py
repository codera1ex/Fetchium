"""Per-job isolated temporary workspace with guaranteed cleanup and path safety."""

import os
import re
import shutil
import sys
from pathlib import Path
from types import TracebackType

_UNSAFE_CHARS_RE = re.compile(r"[^A-Za-z0-9._-]+")


def sanitize_filename(name: str, *, max_length: int = 120) -> str:
    """Sanitize a filename to prevent path traversal and invalid filesystem characters."""
    # Extract only the final path component to defeat directory traversal.
    base = name.replace("\\", "/").split("/")[-1].strip()
    cleaned = _UNSAFE_CHARS_RE.sub("_", base).strip("._")
    if not cleaned:
        cleaned = "media_file"
    return cleaned[:max_length]


class JobWorkspace:
    """Async context manager creating an isolated temp dir cleaned up on exit."""

    def __init__(self, root_dir: Path, job_id: str) -> None:
        safe_job_id = sanitize_filename(job_id, max_length=64)
        self._root_dir = root_dir.resolve()
        self.path = (self._root_dir / safe_job_id).resolve()
        if self._root_dir not in self.path.parents:
            raise ValueError("Resolved workspace path escapes root directory.")

    def safe_path(self, filename: str) -> Path:
        """Return a safe file path strictly inside this job workspace."""
        candidate = (self.path / sanitize_filename(filename)).resolve()
        if self.path not in candidate.parents:
            raise ValueError("Target path escapes job workspace.")
        return candidate

    async def __aenter__(self) -> "JobWorkspace":
        self.path.mkdir(parents=True, exist_ok=True)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        shutil.rmtree(self.path, ignore_errors=True)


def resolve_fast_temp_root(
    configured_root: Path,
    *,
    use_tmpfs: bool = False,
    min_free_bytes: int = 512 * 1024 * 1024,
) -> Path:
    """Use /dev/shm tmpfs on Linux when writable with safe headroom; else configured_root."""
    if not use_tmpfs or not sys.platform.startswith("linux"):
        return configured_root
    shm = Path("/dev/shm")
    if not shm.is_dir() or not os.access(shm, os.W_OK | os.X_OK):
        return configured_root
    try:
        usage = shutil.disk_usage(shm)
    except OSError:
        return configured_root
    if usage.free < min_free_bytes:
        return configured_root
    return shm / "mediasaveo" / "jobs"
