"""Async repository for durable Telegram file_id deduplication cache (SMART-01)."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import MediaCache


class MediaCacheRepository:
    """PostgreSQL L2 storage for (url_hash, format_signature) -> telegram_file_id."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def get_entry(self, *, url_hash: str, format_signature: str) -> MediaCache | None:
        """Look up a cached Telegram file_id and increment hit_count on hit."""
        async with self._session_factory() as session:
            stmt = select(MediaCache).where(
                MediaCache.url_hash == url_hash,
                MediaCache.format_signature == format_signature,
            )
            result = await session.execute(stmt)
            entry = result.scalar_one_or_none()
            if entry is not None:
                await session.execute(
                    update(MediaCache)
                    .where(MediaCache.id == entry.id)
                    .values(
                        hit_count=MediaCache.hit_count + 1,
                        last_hit_at=datetime.now(UTC),
                    )
                )
                await session.commit()
            return entry

    async def upsert_entry(
        self,
        *,
        url_hash: str,
        format_signature: str,
        telegram_file_id: str,
        telegram_file_unique_id: str,
        media_type: str,
        file_size_bytes: int | None = None,
        duration_seconds: int | None = None,
    ) -> None:
        """Insert or update a cached file_id entry."""
        async with self._session_factory() as session:
            stmt = (
                pg_insert(MediaCache)
                .values(
                    url_hash=url_hash,
                    format_signature=format_signature,
                    telegram_file_id=telegram_file_id,
                    telegram_file_unique_id=telegram_file_unique_id,
                    media_type=media_type,
                    file_size_bytes=file_size_bytes,
                    duration_seconds=duration_seconds,
                    hit_count=1,
                    last_hit_at=datetime.now(UTC),
                )
                .on_conflict_do_update(
                    constraint="uq_media_cache_hash_fmt",
                    set_={
                        "telegram_file_id": telegram_file_id,
                        "telegram_file_unique_id": telegram_file_unique_id,
                        "media_type": media_type,
                        "file_size_bytes": file_size_bytes,
                        "duration_seconds": duration_seconds,
                        "last_hit_at": datetime.now(UTC),
                    },
                )
            )
            await session.execute(stmt)
            await session.commit()

    async def delete_entry(self, *, url_hash: str, format_signature: str) -> None:
        """Invalidate a stale or rejected file_id entry."""
        async with self._session_factory() as session:
            await session.execute(
                delete(MediaCache).where(
                    MediaCache.url_hash == url_hash,
                    MediaCache.format_signature == format_signature,
                )
            )
            await session.commit()

    async def purge_by_url_hash(self, *, url_hash: str) -> None:
        """Hard-delete all media_cache rows matching url_hash."""
        async with self._session_factory() as session:
            await session.execute(delete(MediaCache).where(MediaCache.url_hash == url_hash))
            await session.commit()

    async def purge_expired_entries(self, *, ttl_days: int = 7) -> int:
        """Delete only expired file_id cache entries older than ttl_days."""
        cutoff = datetime.now(UTC) - timedelta(days=max(1, ttl_days))
        async with self._session_factory() as session:
            result = await session.execute(
                delete(MediaCache).where(MediaCache.last_hit_at < cutoff)
            )
            await session.commit()
            return int(getattr(result, "rowcount", 0) or 0)

    async def purge_all(self) -> int:
        """Hard-delete any lingering media_cache rows for zero-retention enforcement."""
        async with self._session_factory() as session:
            result = await session.execute(delete(MediaCache))
            await session.commit()
            return int(getattr(result, "rowcount", 0) or 0)
