"""Abstract provider adapter interface for media discovery and download."""

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from pathlib import Path

from core.contracts.media import DiscoveryResult, ProcessingRequest

ProgressCallback = Callable[[int, int | None], Awaitable[None]]


class BaseProviderAdapter(ABC):
    """Contract implemented by all media extraction provider adapters."""

    provider_id: str

    @abstractmethod
    def can_handle(self, url: str) -> bool:
        """Return True if this adapter can inspect/extract the given URL."""

    @abstractmethod
    async def discover(self, url: str, *, max_items: int = 25) -> DiscoveryResult:
        """Inspect URL and return 0, 1, or multiple normalized MediaItem entries."""

    @abstractmethod
    async def download(
        self,
        request: ProcessingRequest,
        workspace_dir: Path,
        *,
        progress_cb: ProgressCallback | None = None,
    ) -> Path:
        """Download the requested media format into workspace_dir and return its path."""
