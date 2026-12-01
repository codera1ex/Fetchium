"""Tests for stale downtime request rejection & same-user latest-link superseding."""

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from aiogram.types import Message

from bot.handlers.urls import handle_url_message
from bot.services.callback_store import InMemoryCallbackStore
from bot.services.orchestrator import OrchestratorJobService
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessedOutput,
)
from core.delivery.router import DeliveryResult
from core.errors.taxonomy import MediaSaveoError
from core.queue.job_queue import DiscoveryTask, ProcessingTask, RedisJobQueue, is_request_stale
from workers.browser_worker import process_browser_discovery_task
from workers.discovery_worker import process_discovery_task
from workers.processing_worker import process_media_task


class _FakeQueueRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}
        self.lists: dict[str, list[str]] = {}
        self.published: list[tuple[str, str]] = []

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        _ = ex
        self.kv[key] = str(value)
        return True

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    async def sadd(self, key: str, member: str) -> int:
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.add(member)
        return len(s) - before

    async def srem(self, key: str, member: str) -> int:
        s = self.sets.get(key, set())
        if member in s:
            s.remove(member)
            return 1
        return 0

    async def expire(self, _key: str, _ttl: int) -> bool:
        return True

    async def lpush(self, key: str, value: str) -> int:
        lst = self.lists.setdefault(key, [])
        lst.insert(0, value)
        return len(lst)

    async def delete(self, *keys: str) -> int:
        count = 0
        for key in keys:
            if self.kv.pop(key, None) is not None:
                count += 1
            if self.sets.pop(key, None) is not None:
                count += 1
            if self.lists.pop(key, None) is not None:
                count += 1
        return count

    async def publish(self, channel: str, message: str) -> int:
        self.published.append((channel, message))
        return 1


class _InMemoryJobRepo:
    def __init__(self) -> None:
        self.jobs: dict[UUID, SimpleNamespace] = {}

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
    ) -> SimpleNamespace:
        job = SimpleNamespace(
            id=job_id,
            user_id=user_id,
            chat_id=chat_id,
            raw_url_redacted=raw_url_redacted,
            normalized_url=normalized_url,
            url_hash=url_hash,
            provider_id=provider_id,
            status=status,
            status_message_id=None,
            error_code=None,
            error_message=None,
            media_items=[],
        )
        self.jobs[job_id] = job
        return job

    async def save_media_items(
        self,
        *,
        job_id: UUID,
        items: list[MediaItem],
        provider_id: str,
    ) -> None:
        job = self.jobs[job_id]
        job.provider_id = provider_id
        job.status = "AWAITING_SELECTION" if items else "COMPLETED"
        job.media_items = [
            SimpleNamespace(
                item_index=it.item_index,
                title=it.title,
                duration_seconds=it.duration_seconds,
                source_media_url=it.source_url,
                thumbnail_url=it.thumbnail_url,
                available_formats={"formats": [f.model_dump(mode="json") for f in it.formats]},
            )
            for it in items
        ]

    async def get_owned_job(self, *, job_id: UUID, user_id: int) -> SimpleNamespace | None:
        job = self.jobs.get(job_id)
        if job and job.user_id == user_id:
            return job
        return None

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
        _ = (selected_format_id, file_size_bytes, cache_hit)
        job = self.jobs[job_id]
        job.status = status
        if status_message_id is not None:
            job.status_message_id = status_message_id
        if error_code is not None:
            job.error_code = error_code
        if error_message is not None:
            job.error_message = error_message

    async def list_active_user_jobs(self, *, user_id: int) -> list[SimpleNamespace]:
        active_statuses = {
            "PENDING",
            "DISCOVERING",
            "AWAITING_SELECTION",
            "QUEUED",
            "PROCESSING",
            "UPLOADING",
        }
        return [
            j for j in self.jobs.values() if j.user_id == user_id and j.status in active_statuses
        ]

    async def purge_job(self, *, job_id: UUID) -> None:
        self.jobs.pop(job_id, None)


@pytest.mark.asyncio
async def test_is_request_stale_and_runtime_startup_tracking() -> None:
    redis = _FakeQueueRedis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]

    started = await queue.record_runtime_startup("processing", started_at=2000.0)
    assert started == 2000.0
    assert await queue.get_runtime_startup("processing") == 2000.0
    await queue.record_worker_heartbeat("processing", ttl_seconds=30)
    assert "runtime:heartbeat:processing" in redis.kv

    # Enqueued before startup boundary -> stale
    assert (
        is_request_stale(
            1950.0,
            started_at=2000.0,
            max_age_seconds=120.0,
            now_ts=2010.0,
        )
        is True
    )
    # Within 3s grace around startup -> not stale
    assert (
        is_request_stale(
            1998.5,
            started_at=2000.0,
            max_age_seconds=120.0,
            now_ts=2010.0,
        )
        is False
    )
    # Older than max_age_seconds -> stale even if after startup
    assert (
        is_request_stale(
            2005.0,
            started_at=2000.0,
            max_age_seconds=120.0,
            now_ts=2200.0,
        )
        is True
    )
    # Fresh live request -> not stale
    assert (
        is_request_stale(
            2050.0,
            started_at=2000.0,
            max_age_seconds=120.0,
            now_ts=2052.0,
        )
        is False
    )


@pytest.mark.asyncio
async def test_stale_telegram_message_rejected_on_bot_downtime_recovery() -> None:
    store = InMemoryCallbackStore()
    job_service = MagicMock()
    job_service.start_discovery = AsyncMock()

    stale_msg = MagicMock(spec=Message)
    stale_msg.from_user = SimpleNamespace(id=101)
    stale_msg.chat = SimpleNamespace(id=101)
    stale_msg.date = datetime.fromtimestamp(1800.0, tz=UTC)
    stale_msg.text = "https://example.com/old-video"
    stale_msg.caption = None
    stale_msg.answer = AsyncMock()

    await handle_url_message(
        stale_msg,
        job_service=job_service,
        callback_store=store,
        bot_started_at=2000.0,
    )
    job_service.start_discovery.assert_not_awaited()
    assert "expired" in stale_msg.answer.call_args.args[0].lower()


@pytest.mark.asyncio
async def test_stale_worker_tasks_declined_without_downloading(tmp_path: Path) -> None:
    fake_redis = _FakeQueueRedis()
    queue = RedisJobQueue(fake_redis)  # type: ignore[arg-type]
    repo = _InMemoryJobRepo()

    # 1. Stale ProcessingTask
    jid = uuid4()
    await repo.create_job(
        job_id=jid,
        user_id=10,
        chat_id=10,
        raw_url_redacted="https://example.com/v",
        normalized_url="https://example.com/v",
        url_hash="a" * 64,
        status="QUEUED",
    )
    await queue.try_acquire_user_slot(user_id=10, job_id=str(jid), max_concurrent=2)

    adapter = MagicMock()
    adapter.download = AsyncMock()
    registry = MagicMock()
    registry.get_by_id.return_value = adapter
    delivery_router = MagicMock()
    delivery_router.try_deliver_cached = AsyncMock()
    delivery_router.deliver_file = AsyncMock()

    stale_task = ProcessingTask(
        job_id=str(jid),
        user_id=10,
        chat_id=10,
        status_message_id=99,
        item_index=0,
        format_signature="mp4_720p",
        enqueued_at=1500.0,
    )
    await process_media_task(
        stale_task,
        job_repo=repo,  # type: ignore[arg-type]
        queue=queue,
        registry=registry,
        processor=MagicMock(),
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=2_000_000_000,
        worker_started_at=2000.0,
        stale_max_age_seconds=120.0,
    )
    adapter.download.assert_not_awaited()
    delivery_router.try_deliver_cached.assert_not_awaited()
    delivery_router.deliver_file.assert_not_awaited()
    assert jid not in repo.jobs
    assert await fake_redis.scard("active_jobs:user:10") == 0
    assert any("Failed" in msg and "expired" in msg.lower() for _, msg in fake_redis.published)

    # 2. Stale DiscoveryTask & Browser DiscoveryTask
    disc_id = uuid4()
    await repo.create_job(
        job_id=disc_id,
        user_id=11,
        chat_id=11,
        raw_url_redacted="https://example.com/d",
        normalized_url="https://example.com/d",
        url_hash="b" * 64,
    )
    disc_adapter = MagicMock()
    disc_adapter.discover = AsyncMock()
    disc_reg = MagicMock()
    disc_reg.resolve.return_value = disc_adapter

    stale_disc = DiscoveryTask(
        job_id=str(disc_id),
        user_id=11,
        chat_id=11,
        url="https://example.com/d",
        enqueued_at=1500.0,
    )
    await process_discovery_task(
        stale_disc,
        registry=disc_reg,
        job_repo=repo,  # type: ignore[arg-type]
        queue=queue,
        worker_started_at=2000.0,
        stale_max_age_seconds=120.0,
    )
    disc_adapter.discover.assert_not_awaited()
    assert disc_id not in repo.jobs

    browser_id = uuid4()
    await repo.create_job(
        job_id=browser_id,
        user_id=12,
        chat_id=12,
        raw_url_redacted="https://example.com/b",
        normalized_url="https://example.com/b",
        url_hash="c" * 64,
    )
    browser_adapter = MagicMock()
    browser_adapter.discover = AsyncMock()
    await process_browser_discovery_task(
        DiscoveryTask(
            job_id=str(browser_id),
            user_id=12,
            chat_id=12,
            url="https://example.com/b",
            enqueued_at=1500.0,
        ),
        adapter=browser_adapter,
        job_repo=repo,  # type: ignore[arg-type]
        queue=queue,
        worker_started_at=2000.0,
        stale_max_age_seconds=120.0,
    )
    browser_adapter.discover.assert_not_awaited()
    assert browser_id not in repo.jobs


@pytest.mark.asyncio
async def test_same_user_supersedes_old_link_while_multi_user_stays_concurrent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("bot.services.orchestrator.validate_url", AsyncMock(return_value=None))
    fake_redis = _FakeQueueRedis()
    queue = RedisJobQueue(fake_redis)  # type: ignore[arg-type]
    repo = _InMemoryJobRepo()
    user_repo = MagicMock()
    user_repo.upsert_user = AsyncMock()

    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )

    def _make_discovery(url: str, title: str) -> DiscoveryResult:
        return DiscoveryResult(
            provider_id="ytdlp",
            normalized_url=url,
            url_hash="x" * 64,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[
                MediaItem(
                    item_index=0,
                    title=title,
                    source_url=url,
                    formats=[fmt],
                )
            ],
            total_available_count=1,
        )

    adapter = MagicMock()
    adapter.discover = AsyncMock(
        side_effect=[
            _make_discovery("https://youtube.com/watch?v=u1_first", "User1 Link1"),
            _make_discovery("https://youtube.com/watch?v=u2_video", "User2 Video"),
            _make_discovery("https://youtube.com/watch?v=u1_second", "User1 Link2"),
        ]
    )
    registry = MagicMock()
    registry.resolve.return_value = adapter

    orchestrator = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=repo,  # type: ignore[arg-type]
        queue=queue,
        registry=registry,
        max_concurrent_jobs_per_user=1,
    )
    cb_store = InMemoryCallbackStore()

    # 1. User 101 starts Link 1 in group -100777 and queues it
    j1_str, _ = await orchestrator.start_discovery(
        user_id=101,
        chat_id=-100777,
        url="https://youtube.com/watch?v=u1_first",
    )
    await orchestrator.enqueue_processing(
        user_id=101,
        chat_id=-100777,
        status_message_id=301,
        job_id=j1_str,
        item_index=0,
        format_signature="mp4_720p",
    )

    # 2. User 202 submits a link in the SAME group -> runs concurrently, does NOT cancel User 101!
    j_other_str, _ = await orchestrator.start_discovery(
        user_id=202,
        chat_id=-100777,
        url="https://youtube.com/watch?v=u2_video",
    )
    await orchestrator.enqueue_processing(
        user_id=202,
        chat_id=-100777,
        status_message_id=302,
        job_id=j_other_str,
        item_index=0,
        format_signature="mp4_720p",
    )
    assert repo.jobs[UUID(j1_str)].status == "QUEUED"
    assert repo.jobs[UUID(j_other_str)].status == "QUEUED"

    # 3. Same User 101 sends Link 2 in group -> supersedes j1_str & auto-queues 720p cleanly!
    msg2 = MagicMock(spec=Message)
    msg2.from_user = SimpleNamespace(id=101)
    msg2.chat = SimpleNamespace(id=-100777, type="group")
    msg2.date = datetime.now(UTC)
    msg2.text = "https://youtube.com/watch?v=u1_second"
    msg2.caption = None
    status_msg2 = MagicMock(spec=Message)
    status_msg2.message_id = 303
    status_msg2.edit_text = AsyncMock()
    msg2.answer = AsyncMock(return_value=status_msg2)

    await handle_url_message(
        msg2,
        job_service=orchestrator,
        callback_store=cb_store,
    )

    # j1_str is superseded & purged from DB, j_other_str for User 202 is untouched, j2 auto-queued!
    assert UUID(j1_str) not in repo.jobs
    assert await queue.get_cancel_reason(j1_str) == "superseded"
    assert await fake_redis.scard("active_jobs:user:101") == 1
    assert repo.jobs[UUID(j_other_str)].status == "QUEUED"

    # Old job button enqueue fails cleanly
    with pytest.raises(MediaSaveoError):
        await orchestrator.enqueue_processing(
            user_id=101,
            chat_id=-100777,
            status_message_id=301,
            job_id=j1_str,
            item_index=0,
            format_signature="mp4_720p",
        )

    # User 101's new job (j2) is already QUEUED directly via direct_mode & runs with User 202's job
    j2_task = ProcessingTask.model_validate_json(fake_redis.lists["queue:process"][0])
    assert j2_task.direct_mode is True
    assert j2_task.source_url == "https://youtube.com/watch?v=u1_second"
    assert await queue.list_active_user_jobs(user_id=101) == [j2_task.job_id]

    # 4. Worker aborts superseded j1 mid-download cleanly without delivering; j2 & j_other succeed
    dl_adapter = MagicMock()
    dl_adapter.provider_id = "ytdlp"
    downloaded_urls: list[str] = []

    async def _dl(req: object, ws_dir: Path, progress_cb: object = None) -> Path:
        _ = progress_cb
        req_jid = req.job_id  # type: ignore[attr-defined]
        src_u = str(getattr(req, "source_url", ""))
        if req_jid == j1_str:
            await asyncio.sleep(2.0)  # Will be interrupted mid-download by _watch_cancel
        downloaded_urls.append(src_u)
        p = ws_dir / "video.mp4"
        p.write_bytes(b"mp4")
        return p

    dl_adapter.download = AsyncMock(side_effect=_dl)
    dl_reg = MagicMock()
    dl_reg.get_by_id.return_value = dl_adapter
    dl_reg.resolve.return_value = dl_adapter

    async def _proc(req: object, _in: Path, ws: object) -> ProcessedOutput:
        kind = getattr(req, "output_kind", OutputKind.VIDEO_MP4)
        out = ws.safe_path("out.mp4")  # type: ignore[attr-defined]
        out.write_bytes(b"ok")
        return ProcessedOutput(
            file_path=out,
            output_kind=kind,
            file_size_bytes=128,
            audio_codec=None,
        )

    proc = MagicMock()
    proc.probe = AsyncMock(return_value=SimpleNamespace(audio_codec=None))
    proc.process = AsyncMock(side_effect=_proc)

    delivered_chats: list[tuple[int, str]] = []
    router = MagicMock()
    router.try_deliver_cached = AsyncMock(return_value=None)

    async def _deliver(**kwargs: object) -> DeliveryResult:
        cap = str(kwargs.get("caption") or "")
        delivered_chats.append((int(str(kwargs["chat_id"])), cap))
        return DeliveryResult(
            via="bot_api",
            telegram_file_id="f",
            telegram_file_unique_id="u",
        )

    router.deliver_file = AsyncMock(side_effect=_deliver)

    await asyncio.gather(
        process_media_task(
            ProcessingTask(
                job_id=j1_str,
                user_id=101,
                chat_id=-100777,
                status_message_id=301,
                item_index=0,
                format_signature="mp4_720p",
            ),
            job_repo=repo,  # type: ignore[arg-type]
            queue=queue,
            registry=dl_reg,
            processor=proc,
            delivery_router=router,
            temp_root=tmp_path,
            max_file_size_bytes=2_000_000_000,
        ),
        process_media_task(
            j2_task,
            job_repo=repo,  # type: ignore[arg-type]
            queue=queue,
            registry=dl_reg,
            processor=proc,
            delivery_router=router,
            temp_root=tmp_path,
            max_file_size_bytes=2_000_000_000,
        ),
        process_media_task(
            ProcessingTask(
                job_id=j_other_str,
                user_id=202,
                chat_id=-100777,
                status_message_id=302,
                item_index=0,
                format_signature="mp4_720p",
            ),
            job_repo=repo,  # type: ignore[arg-type]
            queue=queue,
            registry=dl_reg,
            processor=proc,
            delivery_router=router,
            temp_root=tmp_path,
            max_file_size_bytes=2_000_000_000,
        ),
    )

    assert len(delivered_chats) == 2
    assert "https://youtube.com/watch?v=u1_second" in downloaded_urls
    assert "https://youtube.com/watch?v=u2_video" in downloaded_urls
    assert "https://youtube.com/watch?v=u1_first" not in downloaded_urls
    assert UUID(j2_task.job_id) not in repo.jobs
    assert UUID(j_other_str) not in repo.jobs
    assert UUID(j1_str) not in repo.jobs
    assert await queue.get_cancel_reason(j1_str) is None
