"""Two-tier (Redis L1 + PostgreSQL L2) Telegram file_id deduplication cache (SMART-01)."""

import json
from dataclasses import dataclass

from redis.asyncio import Redis

from database.repositories.cache_repo import MediaCacheRepository

_L1_TTL_SECONDS = 7 * 24 * 3600


@dataclass(frozen=True, slots=True)
class CachedMediaEntry:
    """Resolved Telegram file_id and metadata from cache."""

    telegram_file_id: str
    telegram_file_unique_id: str
    media_type: str
    file_size_bytes: int | None
    duration_seconds: int | None


class TwoTierMediaCache:
    """L1 Redis + L2 PostgreSQL cache for (url_hash, format_signature) -> telegram_file_id."""

    def __init__(
        self,
        *,
        redis_client: Redis | None,
        repo: MediaCacheRepository | None,
        ttl_seconds: int | None = None,
    ) -> None:
        self._redis = redis_client
        self._repo = repo
        self._l1_ttl_seconds = max(60, ttl_seconds) if ttl_seconds is not None else _L1_TTL_SECONDS

    @staticmethod
    def _l1_key(url_hash: str, format_signature: str) -> str:
        return f"cache:fileid:{url_hash}:{format_signature}"

    async def get(self, *, url_hash: str, format_signature: str) -> CachedMediaEntry | None:
        """Look up a cached Telegram file_id in L1 Redis, falling back to L2 PostgreSQL."""
        l1_key = self._l1_key(url_hash, format_signature)
        if self._redis is not None:
            raw = await self._redis.get(l1_key)
            if raw:
                data = json.loads(raw)
                return CachedMediaEntry(
                    telegram_file_id=str(data["telegram_file_id"]),
                    telegram_file_unique_id=str(data["telegram_file_unique_id"]),
                    media_type=str(data["media_type"]),
                    file_size_bytes=data.get("file_size_bytes"),
                    duration_seconds=data.get("duration_seconds"),
                )

        if self._repo is not None:
            row = await self._repo.get_entry(url_hash=url_hash, format_signature=format_signature)
            if row is not None:
                entry = CachedMediaEntry(
                    telegram_file_id=row.telegram_file_id,
                    telegram_file_unique_id=row.telegram_file_unique_id,
                    media_type=row.media_type,
                    file_size_bytes=row.file_size_bytes,
                    duration_seconds=row.duration_seconds,
                )
                if self._redis is not None:
                    await self._write_l1(l1_key, entry)
                return entry

        return None

    async def put(
        self,
        *,
        url_hash: str,
        format_signature: str,
        entry: CachedMediaEntry,
    ) -> None:
        """Persist a newly delivered Telegram file_id to both L1 Redis and L2 PostgreSQL."""
        l1_key = self._l1_key(url_hash, format_signature)
        if self._redis is not None:
            await self._write_l1(l1_key, entry)
        if self._repo is not None:
            await self._repo.upsert_entry(
                url_hash=url_hash,
                format_signature=format_signature,
                telegram_file_id=entry.telegram_file_id,
                telegram_file_unique_id=entry.telegram_file_unique_id,
                media_type=entry.media_type,
                file_size_bytes=entry.file_size_bytes,
                duration_seconds=entry.duration_seconds,
            )

    async def invalidate(self, *, url_hash: str, format_signature: str) -> None:
        """Evict an expired or rejected Telegram file_id from both tiers."""
        if self._redis is not None:
            await self._redis.delete(self._l1_key(url_hash, format_signature))
        if self._repo is not None:
            await self._repo.delete_entry(url_hash=url_hash, format_signature=format_signature)

    async def _write_l1(self, key: str, entry: CachedMediaEntry) -> None:
        assert self._redis is not None
        payload = {
            "telegram_file_id": entry.telegram_file_id,
            "telegram_file_unique_id": entry.telegram_file_unique_id,
            "media_type": entry.media_type,
            "file_size_bytes": entry.file_size_bytes,
            "duration_seconds": entry.duration_seconds,
        }
        await self._redis.set(key, json.dumps(payload), ex=self._l1_ttl_seconds)
