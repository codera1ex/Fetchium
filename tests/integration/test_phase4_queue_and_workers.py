"""Integration tests for RedisJobQueue, processing_worker, cancellation, and cleanup reaper."""

import os
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from core.contracts.media import MediaFormat, OutputKind, ProcessedOutput
from core.delivery.router import DeliveryResult
from core.queue.job_queue import ProcessingTask, RedisJobQueue
from workers.cleanup_worker import reap_orphaned_workspaces
from workers.processing_worker import process_media_task


class _FakeAsyncRedis:
    def __init__(self) -> None:
        self.lists: dict[str, list[str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.kv: dict[str, str] = {}
        self.published: list[tuple[str, str]] = []

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def sadd(self, key: str, value: str) -> int:
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.add(value)
        return len(s) - before

    async def srem(self, key: str, value: str) -> int:
        s = self.sets.get(key, set())
        if value in s:
            s.remove(value)
            return 1
        return 0

    async def expire(self, key: str, seconds: int) -> bool:
        _ = (key, seconds)
        return True

    async def lpush(self, key: str, value: str) -> int:
        lst = self.lists.setdefault(key, [])
        lst.insert(0, value)
        return len(lst)

    async def brpop(self, keys: list[str], timeout: int = 0) -> tuple[str, str] | None:
        _ = timeout
        for key in keys:
            lst = self.lists.get(key)
            if lst:
                return key, lst.pop()
        return None

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        _ = ex
        self.kv[key] = value
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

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


@pytest.mark.asyncio
async def test_redis_job_queue_concurrency_and_cancellation() -> None:
    fake_redis = _FakeAsyncRedis()
    queue = RedisJobQueue(fake_redis)  # type: ignore[arg-type]

    assert await queue.try_acquire_user_slot(user_id=1, job_id="j1", max_concurrent=2) is True
    assert await queue.try_acquire_user_slot(user_id=1, job_id="j2", max_concurrent=2) is True
    assert await queue.try_acquire_user_slot(user_id=1, job_id="j3", max_concurrent=2) is False

    await queue.release_user_slot(user_id=1, job_id="j1")
    assert await queue.try_acquire_user_slot(user_id=1, job_id="j3", max_concurrent=2) is True

    task = ProcessingTask(
        job_id="j2",
        user_id=1,
        chat_id=1,
        status_message_id=99,
        item_index=0,
        format_signature="mp4_720p",
    )
    await queue.enqueue_processing(task)
    dequeued = await queue.dequeue_processing()
    assert dequeued == task

    assert await queue.is_cancelled("j2") is False
    await queue.request_cancel("j2")
    assert await queue.is_cancelled("j2") is True


@pytest.mark.asyncio
async def test_processing_worker_cache_hit_and_mid_job_cancellation(tmp_path: Path) -> None:
    fake_redis = _FakeAsyncRedis()
    queue = RedisJobQueue(fake_redis)  # type: ignore[arg-type]

    job_uuid = uuid4()
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    job_obj = SimpleNamespace(
        id=job_uuid,
        user_id=10,
        normalized_url="https://youtube.com/watch?v=1",
        url_hash="h" * 64,
        provider_id="ytdlp",
        media_items=[
            SimpleNamespace(
                item_index=0,
                title="Test Clip",
                source_media_url="https://example.com/v",
                available_formats={"formats": [fmt.model_dump(mode="json")]},
            )
        ],
    )

    job_repo = MagicMock()
    job_repo.get_owned_job = AsyncMock(return_value=job_obj)
    job_repo.update_status = AsyncMock()

    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.download = AsyncMock()
    registry = MagicMock()
    registry.get_by_id.return_value = adapter

    processor = MagicMock()
    delivery_router = MagicMock()
    delivery_router.try_deliver_cached = AsyncMock(
        return_value=DeliveryResult(
            via="cache",
            telegram_file_id="fid_1",
            telegram_file_unique_id="uniq_1",
        )
    )

    task = ProcessingTask(
        job_id=str(job_uuid),
        user_id=10,
        chat_id=10,
        status_message_id=50,
        item_index=0,
        format_signature="mp4_720p",
    )

    # 1. Cache hit skips download & FFmpeg completely
    await queue.try_acquire_user_slot(user_id=10, job_id=str(job_uuid), max_concurrent=2)
    await process_media_task(
        task,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=2_000_000_000,
    )
    adapter.download.assert_not_awaited()
    assert await fake_redis.scard("active_jobs:user:10") == 0

    # 2. Cache miss + mid-job cancellation cleans up temp workspace
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    raw_file = tmp_path / str(job_uuid) / "raw.mp4"

    async def _fake_download(req: object, ws_dir: Path, progress_cb: object = None) -> Path:
        _ = (req, progress_cb)
        p = ws_dir / "raw.mp4"
        p.write_bytes(b"data")
        await queue.request_cancel(str(job_uuid))
        return p

    adapter.download = AsyncMock(side_effect=_fake_download)
    processor.process = AsyncMock(
        return_value=ProcessedOutput(
            file_path=raw_file,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=100,
        )
    )

    job_repo.purge_job = AsyncMock()
    await process_media_task(
        task,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=2_000_000_000,
    )
    assert not (tmp_path / str(job_uuid)).exists()
    assert job_repo.purge_job.await_count >= 1
    assert job_repo.purge_job.call_args.kwargs["job_id"] == job_uuid
    assert await queue.is_cancelled(str(job_uuid)) is False


def test_reap_orphaned_workspaces_removes_only_expired_dirs(tmp_path: Path) -> None:
    old_dir = tmp_path / "old-job"
    fresh_dir = tmp_path / "fresh-job"
    old_dir.mkdir()
    fresh_dir.mkdir()

    now = time.time()
    os.utime(old_dir, (now - 7200, now - 7200))
    os.utime(fresh_dir, (now - 60, now - 60))

    removed = reap_orphaned_workspaces(tmp_path, ttl_seconds=3600, now_ts=now)
    assert removed == 1
    assert not old_dir.exists()
    assert fresh_dir.exists()
