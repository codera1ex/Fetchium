"""Async repository for jobs and discovered media items with strict ownership checks."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from core.contracts.media import MediaItem as MediaItemDTO
from database.models import Job, MediaItem

ACTIVE_JOB_STATUSES = (
    "PENDING",
    "DISCOVERING",
    "AWAITING_SELECTION",
    "QUEUED",
    "PROCESSING",
    "UPLOADING",
)


class JobRepository:
    """Data access for jobs and media_items enforcing user_id ownership."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def create_job(
        self,
        *,
        job_id: UUID,
        user_id: int,
        chat_id: int,
        raw_url_redacted: str,
        normalized_url: str,
        url_hash: str,
        provider_id: str | None = None,
        status: str = "PENDING",
    ) -> Job:
        """Insert a new job record."""
        async with self._session_factory() as session:
            job = Job(
                id=job_id,
                user_id=user_id,
                chat_id=chat_id,
                raw_url_redacted=raw_url_redacted,
                normalized_url=normalized_url,
                url_hash=url_hash,
                provider_id=provider_id,
                status=status,
            )
            session.add(job)
            await session.commit()
            await session.refresh(job)
            return job

    async def get_owned_job(self, *, job_id: UUID, user_id: int) -> Job | None:
        """Fetch a job only if owned by user_id."""
        async with self._session_factory() as session:
            stmt = (
                select(Job)
                .options(selectinload(Job.media_items))
                .where(Job.id == job_id, Job.user_id == user_id)
            )
            result = await session.execute(stmt)
            return result.scalar_one_or_none()

    async def get_job_by_id(self, job_id: UUID) -> Job | None:
        """Fetch a job by ID (internal worker use)."""
        async with self._session_factory() as session:
            stmt = select(Job).options(selectinload(Job.media_items)).where(Job.id == job_id)
            result = await session.execute(stmt)
            return result.scalar_one_or_none()

    async def save_media_items(
        self,
        *,
        job_id: UUID,
        items: list[MediaItemDTO],
        provider_id: str,
    ) -> None:
        """Persist discovered MediaItem rows for a job."""
        async with self._session_factory() as session:
            await session.execute(
                update(Job)
                .where(Job.id == job_id)
                .values(
                    provider_id=provider_id,
                    status="AWAITING_SELECTION" if items else "COMPLETED",
                    updated_at=datetime.now(UTC),
                )
            )
            for item in items:
                session.add(
                    MediaItem(
                        job_id=job_id,
                        item_index=item.item_index,
                        title=item.title,
                        duration_seconds=item.duration_seconds,
                        source_media_url=item.source_url,
                        thumbnail_url=item.thumbnail_url,
                        available_formats={
                            "formats": [fmt.model_dump(mode="json") for fmt in item.formats]
                        },
                    )
                )
            await session.commit()

    async def update_status(
        self,
        *,
        job_id: UUID,
        status: str,
        status_message_id: int | None = None,
        selected_format_id: str | None = None,
        file_size_bytes: int | None = None,
        cache_hit: bool | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        """Update job lifecycle status and optional metadata."""
        values: dict[str, object] = {
            "status": status,
            "updated_at": datetime.now(UTC),
        }
        if status_message_id is not None:
            values["status_message_id"] = status_message_id
        if selected_format_id is not None:
            values["selected_format_id"] = selected_format_id
        if file_size_bytes is not None:
            values["file_size_bytes"] = file_size_bytes
        if cache_hit is not None:
            values["cache_hit"] = cache_hit
        if error_code is not None:
            values["error_code"] = error_code
        if error_message is not None:
            values["error_message"] = error_message
        if status in {"COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"}:
            values["completed_at"] = datetime.now(UTC)

        async with self._session_factory() as session:
            await session.execute(update(Job).where(Job.id == job_id).values(**values))
            await session.commit()

    async def list_active_user_jobs(self, *, user_id: int) -> list[Job]:
        """Return active jobs owned by user_id."""
        async with self._session_factory() as session:
            stmt = (
                select(Job)
                .where(Job.user_id == user_id, Job.status.in_(ACTIVE_JOB_STATUSES))
                .order_by(Job.created_at.desc())
            )
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def purge_job(self, *, job_id: UUID) -> None:
        """Hard-delete a job and its discovered media items from PostgreSQL."""
        async with self._session_factory() as session:
            await session.execute(delete(MediaItem).where(MediaItem.job_id == job_id))
            await session.execute(delete(Job).where(Job.id == job_id))
            await session.commit()

    async def purge_orphaned_jobs(self, *, max_age_seconds: int = 1800) -> int:
        """Hard-delete stale/orphaned jobs and child media items older than max_age_seconds."""
        cutoff = datetime.now(UTC) - timedelta(seconds=max(60, max_age_seconds))
        async with self._session_factory() as session:
            stale_ids = list(
                (await session.execute(select(Job.id).where(Job.updated_at < cutoff)))
                .scalars()
                .all()
            )
            if not stale_ids:
                return 0
            await session.execute(delete(MediaItem).where(MediaItem.job_id.in_(stale_ids)))
            await session.execute(delete(Job).where(Job.id.in_(stale_ids)))
            await session.commit()
            return len(stale_ids)
