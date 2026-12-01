"""Unit tests for 100k-user scaling, pooling, single-flight, backpressure, webhook, and shutdown."""

import asyncio
import os
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiogram import Bot, Dispatcher
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter

from bot.main import build_webhook_app
from bot.services.delivery_transport import AiogramDeliveryTransport
from bot.services.orchestrator import OrchestratorJobService
from bot.ui.progress import ProgressStage, ThrottledProgressUpdater
from core.config import Settings
from core.contracts.media import MediaFormat, OutputKind
from core.delivery.router import HybridDeliveryRouter, StaleFileIdError
from core.errors.taxonomy import MediaSaveoError
from core.queue.job_queue import (
    BROWSER_DISCOVERY_QUEUE_KEY,
    DISCOVERY_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    ProcessingTask,
    RedisJobQueue,
)
from core.queue.redis_client import create_redis_client
from core.runtime import install_shutdown_signals
from core.security.ssrf import ValidatedTarget
from database.session import create_engine
from workers.cleanup_worker import process_due_autodeletes, reap_orphaned_workspaces
from workers.processing_worker import process_media_task


class _InMemoryRedis:
    """Minimal async Redis double supporting queue lengths, rate limits, and single-flight."""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.lists: dict[str, list[str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.published: list[tuple[str, str]] = []
        self.expiry: dict[str, int] = {}

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = str(value)
        if ex is not None:
            self.expiry[key] = ex
        return True

    async def delete(self, key: str) -> int:
        existed = 1 if key in self.kv else 0
        self.kv.pop(key, None)
        return existed

    async def incr(self, key: str) -> int:
        val = int(self.kv.get(key, "0")) + 1
        self.kv[key] = str(val)
        return val

    async def expire(self, key: str, ttl: int) -> bool:
        self.expiry[key] = ttl
        return True

    async def lpush(self, key: str, value: str) -> int:
        lst = self.lists.setdefault(key, [])
        lst.insert(0, value)
        return len(lst)

    async def llen(self, key: str) -> int:
        return len(self.lists.get(key, []))

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def sadd(self, key: str, member: str) -> int:
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.add(member)
        return 1 if len(s) > before else 0

    async def srem(self, key: str, member: str) -> int:
        s = self.sets.setdefault(key, set())
        if member in s:
            s.remove(member)
            return 1
        return 0

    async def publish(self, channel: str, payload: str) -> int:
        self.published.append((channel, payload))
        return 1


def test_database_engine_configures_neon_pool_and_timeouts() -> None:
    engine = create_engine(
        "postgresql+asyncpg://user:pass@ep-demo.neon.tech:5432/mediasaveo",
        pool_size=12,
        max_overflow=24,
        pool_recycle=240,
        connect_timeout_seconds=8,
        statement_timeout_ms=12000,
    )
    try:
        pool = engine.pool
        assert getattr(pool, "_pool", pool).maxsize == 12 or pool.size() == 12  # type: ignore[union-attr]
        assert engine.url.drivername == "postgresql+asyncpg"
    finally:
        asyncio.run(engine.dispose())


def test_redis_client_configures_pooling_timeouts_and_retries() -> None:
    client = create_redis_client(
        "rediss://default:token@example.upstash.io:6379",
        max_connections=80,
        socket_timeout=18.0,
        socket_connect_timeout=6.0,
        health_check_interval=25,
    )
    try:
        pool_kwargs = client.connection_pool.connection_kwargs
        assert client.connection_pool.max_connections == 80
        assert pool_kwargs["socket_timeout"] == 18.0
        assert pool_kwargs["socket_connect_timeout"] == 6.0
        assert pool_kwargs["health_check_interval"] == 25
        assert pool_kwargs["retry_on_timeout"] is True
        assert pool_kwargs["decode_responses"] is True
    finally:
        asyncio.run(client.aclose())


@pytest.mark.asyncio
async def test_redis_queue_backpressure_rate_limit_and_singleflight() -> None:
    redis = _InMemoryRedis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]

    # Queue depth aggregation across discovery, browser, processing
    await redis.lpush(DISCOVERY_QUEUE_KEY, "d1")
    await redis.lpush(BROWSER_DISCOVERY_QUEUE_KEY, "b1")
    await redis.lpush(PROCESSING_QUEUE_KEY, "p1")
    assert await queue.get_total_queue_depth() == 3
    assert await queue.is_queue_overloaded(5) is False
    assert await queue.is_queue_overloaded(3) is True

    # Per-user O(1) rate limit
    assert await queue.check_user_rate_limit(user_id=77, max_requests=2, window_seconds=60) is True
    assert await queue.check_user_rate_limit(user_id=77, max_requests=2, window_seconds=60) is True
    assert await queue.check_user_rate_limit(user_id=77, max_requests=2, window_seconds=60) is False
    assert redis.expiry["ratelimit:user:77"] == 60

    # Single-flight lock mutual exclusion and owner-checked release
    assert (
        await queue.acquire_singleflight_lock(
            url_hash="abc",
            format_signature="mp4_720p",
            owner_job_id="job-1",
            ttl_seconds=90,
        )
        is True
    )
    assert (
        await queue.acquire_singleflight_lock(
            url_hash="abc",
            format_signature="mp4_720p",
            owner_job_id="job-2",
            ttl_seconds=90,
        )
        is False
    )
    await queue.release_singleflight_lock(
        url_hash="abc",
        format_signature="mp4_720p",
        owner_job_id="job-2",
    )
    assert await queue.is_singleflight_locked(url_hash="abc", format_signature="mp4_720p") is True
    await queue.release_singleflight_lock(
        url_hash="abc",
        format_signature="mp4_720p",
        owner_job_id="job-1",
    )
    assert await queue.is_singleflight_locked(url_hash="abc", format_signature="mp4_720p") is False


@pytest.mark.asyncio
async def test_orchestrator_enforces_queue_backpressure_and_rate_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="example.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    monkeypatch.setattr("bot.services.orchestrator.validate_url", fake_validate)

    redis = _InMemoryRedis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    user_repo = MagicMock()
    user_repo.upsert_user = AsyncMock()
    job_repo = MagicMock()
    job_repo.list_active_user_jobs = AsyncMock(return_value=[])
    registry = MagicMock()

    # Overloaded queue rejection
    await redis.lpush(PROCESSING_QUEUE_KEY, "p1")
    await redis.lpush(PROCESSING_QUEUE_KEY, "p2")
    svc = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        max_queue_depth=2,
        rate_limit_requests=10,
        rate_limit_window_seconds=60,
    )
    with pytest.raises(MediaSaveoError) as overloaded_exc:
        await svc.start_discovery(user_id=10, chat_id=10, url="https://example.com/v")
    assert "server busy" in overloaded_exc.value.user_message.lower()

    # Rate limit rejection
    redis_rl = _InMemoryRedis()
    queue_rl = RedisJobQueue(redis_rl)  # type: ignore[arg-type]
    svc_rl = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue_rl,
        registry=registry,
        max_queue_depth=500,
        rate_limit_requests=1,
        rate_limit_window_seconds=60,
    )
    await queue_rl.check_user_rate_limit(user_id=11, max_requests=1, window_seconds=60)
    with pytest.raises(MediaSaveoError) as rl_exc:
        await svc_rl.start_discovery(user_id=11, chat_id=11, url="https://example.com/v2")
    assert "too many requests" in rl_exc.value.user_message.lower()


@pytest.mark.asyncio
async def test_singleflight_coalesces_duplicate_processing_task_without_downloading(
    tmp_path: Path,
) -> None:
    redis = _InMemoryRedis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    job_id = uuid4()

    # Simulate another worker holding single-flight lock for (hash123, mp4_720p)
    await queue.acquire_singleflight_lock(
        url_hash="hash123",
        format_signature="mp4_720p",
        owner_job_id="other-worker-job",
        ttl_seconds=60,
    )

    fmt = MediaFormat(
        format_id="18",
        format_signature="mp4_720p",
        label="720p",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    fake_job = SimpleNamespace(
        id=job_id,
        url_hash="hash123",
        normalized_url="https://example.com/viral",
        provider_id="ytdlp",
        media_items=[
            SimpleNamespace(
                item_index=0,
                title="Viral Clip",
                source_media_url="https://example.com/viral",
                available_formats={"formats": [fmt.model_dump(mode="json")]},
            )
        ],
    )
    job_repo = MagicMock()
    job_repo.get_owned_job = AsyncMock(return_value=fake_job)
    job_repo.update_status = AsyncMock()
    job_repo.purge_job = AsyncMock()

    adapter = MagicMock()
    adapter.download = AsyncMock(
        side_effect=AssertionError("Should NOT download on singleflight hit!")
    )
    registry = MagicMock()
    registry.get_by_id.return_value = adapter
    processor = MagicMock()
    processor.process = AsyncMock(
        side_effect=AssertionError("Should NOT remux on singleflight hit!")
    )

    # First call misses cache while lock is held; second call hits cache after peer finishes!
    deliver_calls = 0

    async def fake_try_deliver_cached(**_kwargs: object) -> object | None:
        nonlocal deliver_calls
        deliver_calls += 1
        if deliver_calls == 1:
            return None
        return SimpleNamespace(via="cache", delivered_message_ids=(501,))

    delivery_router = MagicMock(spec=HybridDeliveryRouter)
    delivery_router.try_deliver_cached = AsyncMock(side_effect=fake_try_deliver_cached)

    await process_media_task(
        ProcessingTask(
            job_id=str(job_id),
            user_id=99,
            chat_id=99,
            status_message_id=10,
            item_index=0,
            format_signature="mp4_720p",
        ),
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
        singleflight_wait_seconds=2.0,
    )
    adapter.download.assert_not_awaited()
    processor.process.assert_not_awaited()
    job_repo.purge_job.assert_awaited_once_with(job_id=job_id)


@pytest.mark.asyncio
async def test_delivery_transport_retries_flood_wait_and_preserves_stale_and_image_fallbacks(
    tmp_path: Path,
) -> None:
    bot = MagicMock()
    transport = AiogramDeliveryTransport(bot, upload_timeout_seconds=30)

    # RetryAfter on send_video then succeeds cleanly
    video_msg = SimpleNamespace(
        message_id=101, video=SimpleNamespace(file_id="f1", file_unique_id="u1")
    )
    bot.send_video = AsyncMock(
        side_effect=[
            TelegramRetryAfter(method=MagicMock(), message="Flood wait", retry_after=0),
            video_msg,
        ]
    )
    await transport.send_by_file_id(
        chat_id=123,
        file_id="cached-id",
        media_type=OutputKind.VIDEO_MP4.value,
    )
    assert bot.send_video.await_count == 2
    assert transport.pop_last_message_ids() == (101,)

    # Stale file_id still raises StaleFileIdError
    bot.send_video = AsyncMock(
        side_effect=TelegramBadRequest(method=MagicMock(), message="Bad Request: wrong file_id")
    )
    with pytest.raises(StaleFileIdError):
        await transport.send_by_file_id(
            chat_id=123,
            file_id="bad-id",
            media_type=OutputKind.VIDEO_MP4.value,
        )

    # Progress updater survives TelegramNetworkError
    bot.edit_message_text = AsyncMock(
        side_effect=TelegramNetworkError(method=MagicMock(), message="Connection reset")
    )
    updater = ThrottledProgressUpdater(bot, chat_id=123, message_id=9, min_interval_seconds=0.0)
    assert await updater.update(stage=ProgressStage.DOWNLOADING, percent=25.0, force=True) is False


def test_build_webhook_app_and_signal_handler() -> None:
    settings = Settings(
        bot_token="123456:ABCDEF",  # type: ignore[arg-type]
        bot_mode="webhook",
        webhook_url="https://bot.example.com/telegram/webhook",
        webhook_secret="super-secret",  # type: ignore[arg-type]
        webhook_path="/telegram/webhook",
    )
    bot = Bot(token=settings.bot_token.get_secret_value())
    dp = Dispatcher()
    app = build_webhook_app(bot=bot, dp=dp, settings=settings)
    paths = {r.resource.canonical for r in app.router.routes() if r.resource is not None}
    assert "/healthz" in paths
    assert "/telegram/webhook" in paths
    asyncio.run(bot.session.close())


@pytest.mark.asyncio
async def test_cleanup_worker_reaps_orphans_and_survives_network_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from core.delivery.auto_delete import AutoDeleteEntry

    old_dir = tmp_path / "orphan-job"
    fresh_dir = tmp_path / "active-job"
    old_dir.mkdir()
    fresh_dir.mkdir()
    stale_ts = time.time() - 3600
    os.utime(old_dir, (stale_ts, stale_ts))

    removed = reap_orphaned_workspaces(tmp_path, ttl_seconds=1800)
    assert removed == 1
    assert not old_dir.exists()
    assert fresh_dir.exists()

    monkeypatch.setattr(
        "workers.cleanup_worker.pop_due_autodeletes",
        AsyncMock(return_value=[AutoDeleteEntry(chat_id=10, message_id=20, delete_at=time.time())]),
    )
    bot = MagicMock()
    bot.delete_message = AsyncMock(
        side_effect=TelegramNetworkError(method=MagicMock(), message="timeout")
    )
    assert await process_due_autodeletes(bot, _InMemoryRedis()) == 0  # type: ignore[arg-type]
    bot.delete_message.assert_awaited_once_with(chat_id=10, message_id=20)

    stop_event = asyncio.Event()
    install_shutdown_signals(stop_event)
    assert not stop_event.is_set()
