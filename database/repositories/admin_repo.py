"""Async repository for admin statistics, provider overrides, and immutable audit logs."""

from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import AdminAuditLog, Job, MediaCache, ProviderRegistry, TelegramGroup, User
from database.repositories.job_repo import ACTIVE_JOB_STATUSES


class AdminRepository:
    """Data access for the Telegram Admin Control Center (ADM-01..05)."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def get_stats_24h(self) -> dict[str, int]:
        """Return 24-hour user, group, job, and cache statistics."""
        since = datetime.now(UTC) - timedelta(hours=24)
        async with self._session_factory() as session:
            total_jobs = await session.scalar(
                select(func.count(Job.id)).where(Job.created_at >= since)
            )
            cache_hits = await session.scalar(
                select(func.count(Job.id)).where(Job.created_at >= since, Job.cache_hit.is_(True))
            )
            failed_jobs = await session.scalar(
                select(func.count(Job.id)).where(Job.created_at >= since, Job.status == "FAILED")
            )
            active_jobs = await session.scalar(
                select(func.count(Job.id)).where(Job.status.in_(ACTIVE_JOB_STATUSES))
            )
            cached_entries = await session.scalar(select(func.count(MediaCache.id)))
            total_users = await session.scalar(select(func.count(User.telegram_user_id)))
            dau_24h = await session.scalar(
                select(func.count(User.telegram_user_id)).where(User.last_active_at >= since)
            )
            completed_jobs = await session.scalar(
                select(func.count(Job.id)).where(Job.created_at >= since, Job.status == "COMPLETED")
            )
            total_groups = await session.scalar(
                select(func.count(TelegramGroup.telegram_chat_id)).where(
                    TelegramGroup.is_active.is_(True)
                )
            )
            daily_active_groups = await session.scalar(
                select(func.count(TelegramGroup.telegram_chat_id)).where(
                    TelegramGroup.is_active.is_(True),
                    TelegramGroup.last_active_at >= since,
                )
            )
            group_downloads_total = await session.scalar(
                select(func.coalesce(func.sum(TelegramGroup.total_downloads), 0))
            )
            group_interactions_total = await session.scalar(
                select(func.coalesce(func.sum(TelegramGroup.total_interactions), 0))
            )
            return {
                "total_users": int(total_users or 0),
                "dau_24h": int(dau_24h or 0),
                "total_groups": int(total_groups or 0),
                "daily_active_groups": int(daily_active_groups or 0),
                "group_downloads_total": int(group_downloads_total or 0),
                "group_interactions_total": int(group_interactions_total or 0),
                "total_jobs_24h": int(total_jobs or 0),
                "completed_jobs_24h": int(completed_jobs or 0),
                "cache_hits_24h": int(cache_hits or 0),
                "failed_jobs_24h": int(failed_jobs or 0),
                "active_jobs": int(active_jobs or 0),
                "cached_entries": int(cached_entries or 0),
            }

    async def list_top_groups(self, *, limit: int = 4) -> list[TelegramGroup]:
        """Return most active groups ordered by downloads, interactions, and recency."""
        async with self._session_factory() as session:
            stmt = (
                select(TelegramGroup)
                .where(TelegramGroup.is_active.is_(True))
                .order_by(
                    TelegramGroup.total_downloads.desc(),
                    TelegramGroup.total_interactions.desc(),
                    TelegramGroup.last_active_at.desc(),
                )
                .limit(limit)
            )
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def list_all_groups(self) -> list[TelegramGroup]:
        """Return all tracked groups (active and inactive) for admin Excel export."""
        async with self._session_factory() as session:
            stmt = select(TelegramGroup).order_by(
                TelegramGroup.is_active.desc(),
                TelegramGroup.total_downloads.desc(),
                TelegramGroup.total_interactions.desc(),
                TelegramGroup.last_active_at.desc(),
            )
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def list_recent_errors(self, *, limit: int = 5) -> list[Job]:
        """Return recent failed jobs for /stats operator inspection."""
        async with self._session_factory() as session:
            stmt = (
                select(Job)
                .where(Job.status == "FAILED")
                .order_by(Job.created_at.desc())
                .limit(limit)
            )
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def list_active_jobs(self, *, limit: int = 10) -> list[Job]:
        """Return currently active jobs across all users."""
        async with self._session_factory() as session:
            stmt = (
                select(Job)
                .where(Job.status.in_(ACTIVE_JOB_STATUSES))
                .order_by(Job.created_at.desc())
                .limit(limit)
            )
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def set_provider_status(self, *, provider_id: str, status: str) -> None:
        """Persist provider enabled/disabled status override."""
        async with self._session_factory() as session:
            await session.execute(
                update(ProviderRegistry)
                .where(ProviderRegistry.provider_id == provider_id)
                .values(status=status, updated_at=datetime.now(UTC))
            )
            await session.commit()

    async def record_audit_log(
        self,
        *,
        admin_user_id: int,
        command: str,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """Write an immutable audit log entry for an administrative action."""
        async with self._session_factory() as session:
            session.add(
                AdminAuditLog(
                    admin_user_id=admin_user_id,
                    command=command,
                    payload=payload or {},
                )
            )
            await session.commit()
