"""Unit tests for 2-tier media_cache and HybridDeliveryRouter (Bot API + Bot-Token MTProto)."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram.exceptions import TelegramBadRequest

from bot.services.delivery_transport import AiogramDeliveryTransport
from core.cache.media_cache import CachedMediaEntry, TwoTierMediaCache
from core.contracts.media import OutputKind, ProcessedOutput
from core.delivery.router import HybridDeliveryRouter
from core.errors.taxonomy import ErrorCode, MediaSaveoError


class _FakeRedisCache:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        return self.store.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        _ = ex
        self.store[key] = value
        return True

    async def delete(self, key: str) -> int:
        return 1 if self.store.pop(key, None) is not None else 0


class _FakeCacheRepo:
    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], SimpleNamespace] = {}

    async def get_entry(self, *, url_hash: str, format_signature: str) -> SimpleNamespace | None:
        return self.rows.get((url_hash, format_signature))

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
        self.rows[(url_hash, format_signature)] = SimpleNamespace(
            telegram_file_id=telegram_file_id,
            telegram_file_unique_id=telegram_file_unique_id,
            media_type=media_type,
            file_size_bytes=file_size_bytes,
            duration_seconds=duration_seconds,
        )

    async def delete_entry(self, *, url_hash: str, format_signature: str) -> None:
        self.rows.pop((url_hash, format_signature), None)


@pytest.mark.asyncio
async def test_two_tier_cache_l2_backfill_and_invalidate() -> None:
    redis = _FakeRedisCache()
    repo = _FakeCacheRepo()
    cache = TwoTierMediaCache(redis_client=redis, repo=repo)  # type: ignore[arg-type]

    await repo.upsert_entry(
        url_hash="h1",
        format_signature="mp4_720p",
        telegram_file_id="fid_123",
        telegram_file_unique_id="uniq_123",
        media_type=OutputKind.VIDEO_MP4.value,
        file_size_bytes=1_000_000,
        duration_seconds=30,
    )

    hit = await cache.get(url_hash="h1", format_signature="mp4_720p")
    assert hit is not None
    assert hit.telegram_file_id == "fid_123"
    # L1 Redis was backfilled
    assert "cache:fileid:h1:mp4_720p" in redis.store

    await cache.invalidate(url_hash="h1", format_signature="mp4_720p")
    assert await cache.get(url_hash="h1", format_signature="mp4_720p") is None


@pytest.mark.asyncio
async def test_hybrid_delivery_cache_hit_and_stale_invalidation() -> None:
    redis = _FakeRedisCache()
    repo = _FakeCacheRepo()
    cache = TwoTierMediaCache(redis_client=redis, repo=repo)  # type: ignore[arg-type]
    await cache.put(
        url_hash="h2",
        format_signature="mp4_1080p",
        entry=CachedMediaEntry(
            telegram_file_id="cached_fid",
            telegram_file_unique_id="cached_uniq",
            media_type=OutputKind.VIDEO_MP4.value,
            file_size_bytes=5_000_000,
            duration_seconds=45,
        ),
    )

    bot = MagicMock()
    bot.send_video = AsyncMock()
    default_router = HybridDeliveryRouter(transport=AiogramDeliveryTransport(bot), cache=cache)
    assert (
        await default_router.try_deliver_cached(
            chat_id=10,
            url_hash="h2",
            format_signature="mp4_1080p",
            caption="Test",
        )
        is None
    )

    router = HybridDeliveryRouter(
        transport=AiogramDeliveryTransport(bot),
        cache=cache,
        enable_cache_persistence=True,
    )

    res = await router.try_deliver_cached(
        chat_id=10,
        url_hash="h2",
        format_signature="mp4_1080p",
        caption="Test",
    )
    assert res is not None
    assert res.via == "cache"
    bot.send_video.assert_awaited_once()

    # Stale file_id triggers invalidation
    bot.send_video.side_effect = TelegramBadRequest(
        method=MagicMock(),
        message="Bad Request: wrong file identifier",
    )
    stale_res = await router.try_deliver_cached(
        chat_id=10,
        url_hash="h2",
        format_signature="mp4_1080p",
    )
    assert stale_res is None
    assert await cache.get(url_hash="h2", format_signature="mp4_1080p") is None


@pytest.mark.asyncio
async def test_hybrid_delivery_routes_bot_api_vs_mtproto_vs_oversize(tmp_path: Path) -> None:
    redis = _FakeRedisCache()
    repo = _FakeCacheRepo()
    cache = TwoTierMediaCache(redis_client=redis, repo=repo)  # type: ignore[arg-type]

    bot = MagicMock()
    bot.send_video = AsyncMock(
        return_value=SimpleNamespace(
            video=SimpleNamespace(file_id="new_fid", file_unique_id="new_uniq")
        )
    )
    mtproto = MagicMock()
    mtproto.upload_media = AsyncMock(return_value=(None, "mt_doc_999"))

    router = HybridDeliveryRouter(
        transport=AiogramDeliveryTransport(bot),
        cache=cache,
        mtproto=mtproto,
        bot_api_max_bytes=50 * 1024 * 1024,
        max_file_size_bytes=2000 * 1024 * 1024,
    )

    sample = tmp_path / "video.mp4"
    sample.write_bytes(b"mp4bytes")

    # 1. Small file (<50 MB) -> Bot API + zero-retention (not persisted to cache by default)
    small_out = ProcessedOutput(
        file_path=sample,
        output_kind=OutputKind.VIDEO_MP4,
        file_size_bytes=10 * 1024 * 1024,
        duration_seconds=20,
        width=1280,
        height=720,
    )
    small_res = await router.deliver_file(
        chat_id=1,
        url_hash="h_small",
        format_signature="mp4_720p",
        output=small_out,
    )
    assert small_res.via == "bot_api"
    assert small_res.telegram_file_id == "new_fid"
    assert await cache.get(url_hash="h_small", format_signature="mp4_720p") is None

    # 2. Large file (>=50 MB, <=2 GB) -> Bot-Token MTProto
    large_out = ProcessedOutput(
        file_path=sample,
        output_kind=OutputKind.VIDEO_MP4,
        file_size_bytes=150 * 1024 * 1024,
        duration_seconds=600,
        width=1920,
        height=1080,
    )
    large_res = await router.deliver_file(
        chat_id=1,
        url_hash="h_large",
        format_signature="mp4_1080p",
        output=large_out,
    )
    assert large_res.via == "mtproto"
    assert large_res.telegram_file_unique_id == "mt_doc_999"
    mtproto.upload_media.assert_awaited_once()

    # 3. Over 2 GB -> FILE_TOO_LARGE
    huge_out = ProcessedOutput(
        file_path=sample,
        output_kind=OutputKind.VIDEO_MP4,
        file_size_bytes=2500 * 1024 * 1024,
    )
    with pytest.raises(MediaSaveoError) as exc_info:
        await router.deliver_file(
            chat_id=1,
            url_hash="h_huge",
            format_signature="mp4_2160p",
            output=huge_out,
        )
    assert exc_info.value.code == ErrorCode.FILE_TOO_LARGE
