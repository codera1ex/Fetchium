"""Clean application facade decoupling bot/ handlers from core/ and workers/."""

from dataclasses import dataclass
from typing import Protocol

from core.contracts.media import DiscoveryResult


@dataclass(frozen=True, slots=True)
class JobStatusSnapshot:
    """User-facing summary of an active or recent job for /status."""

    job_id: str
    title: str
    stage: str
    progress_pct: int | None = None


class BotJobService(Protocol):
    """Facade implemented by Phase 4 orchestrator/worker dispatchers."""

    async def start_discovery(
        self,
        *,
        user_id: int,
        chat_id: int,
        url: str,
        prefer_audio: bool = False,
    ) -> tuple[str, DiscoveryResult]:
        """Validate/inspect URL and return (job_id, DiscoveryResult)."""

    async def get_discovery(self, job_id: str) -> DiscoveryResult | None:
        """Retrieve stored DiscoveryResult for pagination or back-navigation."""

    async def enqueue_processing(
        self,
        *,
        user_id: int,
        chat_id: int,
        status_message_id: int,
        job_id: str,
        item_index: int,
        format_signature: str,
    ) -> None:
        """Enqueue background download/remux/upload for the chosen item & format."""

    async def cancel_job(self, *, user_id: int, job_id: str) -> bool:
        """Cancel a specific job owned by user_id; return True if cancelled."""

    async def cancel_all_user_jobs(self, *, user_id: int) -> int:
        """Cancel all active jobs for user_id; return count cancelled."""

    async def list_user_jobs(self, *, user_id: int) -> list[JobStatusSnapshot]:
        """Return active jobs for /status."""
