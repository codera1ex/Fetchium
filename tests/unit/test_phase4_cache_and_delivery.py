"""Unit tests for 2-tier media_cache and HybridDeliveryRouter (Bot API + Bot-Token MTProto)."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiogram.exceptions import TelegramBadRequest

from bot.services.delivery_transport import AiogramDeliveryTransport
from core.cache.media_cache import CachedMediaEntry, TwoTierMediaCache
from core.contracts.media import OutputKind, ProcessedOutput
from core.delivery.router import HybridDeliveryRouter, is_cache_bypass_url
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.queue.job_queue import ProcessingTask
from workers.processing_worker import process_media_task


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


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://www.instagram.com/reel/C123/", True),
        ("https://instagram.com/p/C123/", True),
        ("https://instagr.am/p/C123/", True),
        ("https://www.youtube.com/watch?v=dQw4w9WgXcQ", True),
        ("https://m.youtube.com/shorts/abc123", True),
        ("https://youtu.be/dQw4w9WgXcQ", True),
        ("https://www.youtube-nocookie.com/embed/dQw4w9WgXcQ", True),
        ("https://www.pinterest.com/pin/123456/", True),
        ("https://in.pinterest.com/pin/123456/", True),
        ("https://pin.it/abc123", True),
        ("https://www.tiktok.com/@user/video/123", False),
        ("https://vimeo.com/123456", False),
        ("https://notinstagram.com/reel/123", False),
        ("", False),
        (None, False),
    ],
)
def test_is_cache_bypass_url_domain_matching(url: str | None, expected: bool) -> None:
    assert is_cache_bypass_url(url) is expected


@pytest.mark.asyncio
async def test_selective_cache_bypass_for_ig_yt_pinterest_and_cache_enabled_for_other_domains(
    tmp_path: Path,
) -> None:
    redis = _FakeRedisCache()
    repo = _FakeCacheRepo()
    cache = TwoTierMediaCache(redis_client=redis, repo=repo)  # type: ignore[arg-type]

    bot = MagicMock()
    bot.send_video = AsyncMock(
        return_value=SimpleNamespace(
            video=SimpleNamespace(file_id="fresh_fid", file_unique_id="fresh_uniq")
        )
    )
    router = HybridDeliveryRouter(
        transport=AiogramDeliveryTransport(bot),
        cache=cache,
        enable_cache_persistence=True,
    )

    sample = tmp_path / "video.mp4"
    sample.write_bytes(b"mp4bytes")
    out = ProcessedOutput(
        file_path=sample,
        output_kind=OutputKind.VIDEO_MP4,
        file_size_bytes=8,
        duration_seconds=12,
        width=720,
        height=1280,
    )

    # Pre-seed cache for Instagram URL: try_deliver_cached MUST still bypass it
    ig_url = "https://www.instagram.com/reel/ABC123/"
    await cache.put(
        url_hash="ig_hash",
        format_signature="best_hd",
        entry=CachedMediaEntry(
            telegram_file_id="stale_ig_fid",
            telegram_file_unique_id="stale_ig_uniq",
            media_type=OutputKind.VIDEO_MP4.value,
            file_size_bytes=8,
            duration_seconds=12,
        ),
    )
    assert (
        await router.try_deliver_cached(
            chat_id=10,
            url_hash="ig_hash",
            format_signature="best_hd",
            source_url=ig_url,
        )
        is None
    )

    # deliver_file on YouTube URL MUST NOT persist to media_cache
    yt_url = "https://youtu.be/xyz999"
    await router.deliver_file(
        chat_id=10,
        url_hash="yt_hash",
        format_signature="best_hd",
        output=out,
        source_url=yt_url,
    )
    assert await cache.get(url_hash="yt_hash", format_signature="best_hd") is None

    # Non-bypass domain (e.g. TikTok/Vimeo) persists on deliver_file and hits try_deliver_cached
    other_url = "https://www.tiktok.com/@creator/video/987654"
    res = await router.deliver_file(
        chat_id=10,
        url_hash="other_hash",
        format_signature="mp4_720p",
        output=out,
        source_url=other_url,
    )
    assert res.via == "bot_api"
    assert await cache.get(url_hash="other_hash", format_signature="mp4_720p") is not None

    bot.send_video.reset_mock()
    hit = await router.try_deliver_cached(
        chat_id=10,
        url_hash="other_hash",
        format_signature="mp4_720p",
        source_url=other_url,
    )
    assert hit is not None
    assert hit.via == "cache"
    assert hit.telegram_file_id == "fresh_fid"
    bot.send_video.assert_awaited_once()


@pytest.mark.asyncio
async def test_processing_worker_selective_media_cache_hit_vs_bypass(tmp_path: Path) -> None:
    redis = _FakeRedisCache()
    repo = _FakeCacheRepo()
    cache = TwoTierMediaCache(redis_client=redis, repo=repo)  # type: ignore[arg-type]

    bot = MagicMock()
    bot.send_video = AsyncMock(
        return_value=SimpleNamespace(
            message_id=701,
            video=SimpleNamespace(file_id="cached_other_fid", file_unique_id="cached_other_uniq"),
        )
    )
    bot.send_chat_action = AsyncMock()
    router = HybridDeliveryRouter(
        transport=AiogramDeliveryTransport(bot),
        cache=cache,
        enable_cache_persistence=True,
    )

    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=False)
    queue.publish_progress = AsyncMock()
    queue.release_user_slot = AsyncMock()

    async def _fake_dl(_req: object, ws_dir: Path, **_kw: object) -> Path:
        p = ws_dir / "dl.mp4"
        p.write_bytes(b"video-bytes")
        return p

    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.download = AsyncMock(side_effect=_fake_dl)
    registry = MagicMock()
    registry.resolve.return_value = adapter
    registry.get_by_id.return_value = adapter

    async def _fake_proc(_req: object, _in: Path, ws: object) -> ProcessedOutput:
        out_p = ws.safe_path("out.mp4")  # type: ignore[attr-defined]
        out_p.write_bytes(b"processed-bytes")
        return ProcessedOutput(
            file_path=out_p,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=15,
            duration_seconds=8,
            width=720,
            height=1280,
            audio_codec="aac",
        )

    processor = MagicMock()
    processor.process = AsyncMock(side_effect=_fake_proc)

    # 1. Repeat requests on non-bypass domain (e.g. Vimeo) cache on run 1 and hit cache on run 2
    other_task_1 = ProcessingTask(
        job_id=str(uuid4()),
        user_id=10,
        chat_id=10,
        status_message_id=1,
        item_index=0,
        format_signature="best_hd",
        direct_mode=True,
        source_url="https://vimeo.com/123456",
        url_hash="v" * 64,
    )
    await process_media_task(
        other_task_1,
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )
    assert adapter.download.await_count == 1
    assert await cache.get(url_hash="v" * 64, format_signature="best_hd") is not None

    other_task_2 = ProcessingTask(
        job_id=str(uuid4()),
        user_id=11,
        chat_id=11,
        status_message_id=2,
        item_index=0,
        format_signature="best_hd",
        direct_mode=True,
        source_url="https://vimeo.com/123456",
        url_hash="v" * 64,
    )
    await process_media_task(
        other_task_2,
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )
    # Cache hit: download not called a second time
    assert adapter.download.await_count == 1

    # 2. Repeat requests on Pinterest/IG/YT always bypass cache read & write
    pin_task_1 = ProcessingTask(
        job_id=str(uuid4()),
        user_id=12,
        chat_id=12,
        status_message_id=3,
        item_index=0,
        format_signature="best_hd",
        direct_mode=True,
        source_url="https://pin.it/abc123",
        url_hash="p" * 64,
    )
    await process_media_task(
        pin_task_1,
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )
    assert adapter.download.await_count == 2
    assert await cache.get(url_hash="p" * 64, format_signature="best_hd") is None

    pin_task_2 = ProcessingTask(
        job_id=str(uuid4()),
        user_id=13,
        chat_id=13,
        status_message_id=4,
        item_index=0,
        format_signature="best_hd",
        direct_mode=True,
        source_url="https://pin.it/abc123",
        url_hash="p" * 64,
    )
    await process_media_task(
        pin_task_2,
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )
    assert adapter.download.await_count == 3
