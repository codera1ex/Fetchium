"""Zero-retention tests proving all downloaded URLs, metadata, files, and caches are purged."""

from __future__ import annotations

import inspect
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.dialects import postgresql

from bot.services.callback_store import CallbackPayload, RedisCallbackStore
from bot.services.delivery_transport import AiogramDeliveryTransport
from bot.services.orchestrator import OrchestratorJobService
from core.cache.media_cache import TwoTierMediaCache
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessedOutput,
)
from core.delivery.router import HybridDeliveryRouter
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.queue.job_queue import DiscoveryTask, ProcessingTask, RedisJobQueue
from database.models import Job, MediaCache, User
from database.models import MediaItem as MediaItemRow
from database.repositories.cache_repo import MediaCacheRepository
from database.repositories.job_repo import JobRepository
from workers.browser_worker import process_browser_discovery_task
from workers.cleanup_worker import purge_orphaned_db_records
from workers.discovery_worker import process_discovery_task
from workers.processing_worker import process_media_task


class _FakeRedisFull:
    """In-memory async Redis supporting strings, sets, lists, and scan_iter."""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}
        self.lists: dict[str, list[str]] = {}
        self.published: list[tuple[str, str]] = []

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool | None:
        _ = ex
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        return True

    async def incr(self, key: str) -> int:
        val = int(self.kv.get(key, "0")) + 1
        self.kv[key] = str(val)
        return val

    async def expire(self, key: str, ttl: int) -> bool:
        _ = (key, ttl)
        return True

    async def delete(self, *keys: str) -> int:
        count = 0
        for key in keys:
            if key in self.kv:
                del self.kv[key]
                count += 1
            if key in self.sets:
                del self.sets[key]
                count += 1
            if key in self.lists:
                del self.lists[key]
                count += 1
        return count

    async def sadd(self, key: str, *members: str) -> int:
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.update(members)
        return len(s) - before

    async def srem(self, key: str, *members: str) -> int:
        s = self.sets.get(key, set())
        before = len(s)
        for m in members:
            s.discard(m)
        return before - len(s)

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    async def rpush(self, key: str, value: str) -> int:
        lst = self.lists.setdefault(key, [])
        lst.append(value)
        return len(lst)

    async def lpush(self, key: str, value: str) -> int:
        lst = self.lists.setdefault(key, [])
        lst.insert(0, value)
        return len(lst)

    async def llen(self, key: str) -> int:
        return len(self.lists.get(key, []))

    async def publish(self, channel: str, msg: str) -> int:
        self.published.append((channel, msg))
        return 1

    async def scan_iter(self, match: str = "*") -> AsyncIterator[str]:
        prefix = match.rstrip("*")
        for key in list(self.kv.keys()) + list(self.sets.keys()):
            if key.startswith(prefix):
                yield key


class _ZeroRetentionFakeDB:
    """In-memory database store preserving users while allowing hard deletes of jobs/caches."""

    def __init__(self) -> None:
        self.users: dict[int, User] = {}
        self.jobs: dict[UUID, SimpleNamespace] = {}
        self.media_items: dict[UUID, list[SimpleNamespace]] = {}
        self.media_cache: dict[tuple[str, str], SimpleNamespace] = {}

    async def upsert_user(self, telegram_user_id: int) -> None:
        self.users.setdefault(
            telegram_user_id,
            User(telegram_user_id=telegram_user_id, is_banned=False),
        )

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
            updated_at=datetime.now(UTC),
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
        rows = [
            SimpleNamespace(
                job_id=job_id,
                item_index=it.item_index,
                title=it.title,
                duration_seconds=it.duration_seconds,
                source_media_url=it.source_url,
                thumbnail_url=it.thumbnail_url,
                available_formats={"formats": [f.model_dump(mode="json") for f in it.formats]},
            )
            for it in items
        ]
        job.media_items = rows
        self.media_items[job_id] = rows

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
        job.updated_at = datetime.now(UTC)
        if status_message_id is not None:
            job.status_message_id = status_message_id
        if error_code is not None:
            job.error_code = error_code
        if error_message is not None:
            job.error_message = error_message

    async def list_active_user_jobs(self, *, user_id: int) -> list[SimpleNamespace]:
        active = {
            "PENDING",
            "DISCOVERING",
            "AWAITING_SELECTION",
            "QUEUED",
            "PROCESSING",
            "UPLOADING",
        }
        return [j for j in self.jobs.values() if j.user_id == user_id and j.status in active]

    async def purge_job(self, *, job_id: UUID) -> None:
        self.media_items.pop(job_id, None)
        self.jobs.pop(job_id, None)

    async def purge_orphaned_jobs(self, *, max_age_seconds: int = 1800) -> int:
        cutoff = datetime.now(UTC) - timedelta(seconds=max(60, max_age_seconds))
        stale_ids = [jid for jid, job in self.jobs.items() if job.updated_at < cutoff]
        for jid in stale_ids:
            self.media_items.pop(jid, None)
            self.jobs.pop(jid, None)
        return len(stale_ids)

    async def purge_by_url_hash(self, *, url_hash: str) -> None:
        for key in [k for k in self.media_cache if k[0] == url_hash]:
            del self.media_cache[key]

    async def purge_expired_entries(self, *, ttl_days: int = 7) -> int:
        cutoff = datetime.now(UTC) - timedelta(days=max(1, ttl_days))
        expired_keys = [
            key
            for key, entry in self.media_cache.items()
            if getattr(entry, "last_hit_at", datetime.now(UTC)) < cutoff
        ]
        for key in expired_keys:
            del self.media_cache[key]
        return len(expired_keys)

    async def purge_all(self) -> int:
        count = len(self.media_cache)
        self.media_cache.clear()
        return count


def _sample_discovery(url: str = "https://example.com/watch?v=zr1") -> DiscoveryResult:
    return DiscoveryResult(
        provider_id="ytdlp",
        normalized_url=url,
        url_hash="z" * 64,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[
            MediaItem(
                item_index=0,
                title="Zero Retention Video",
                source_url=url,
                formats=[
                    MediaFormat(
                        format_id="720",
                        format_signature="mp4_720p",
                        label="720p MP4",
                        ext="mp4",
                        output_kind=OutputKind.VIDEO_MP4,
                    )
                ],
            )
        ],
        total_available_count=1,
    )


@pytest.mark.asyncio
async def test_repository_purge_emits_hard_delete_sql_without_touching_users() -> None:
    executed_sql: list[str] = []

    class _FakeExecResult:
        def __init__(self, rowcount: int = 1, scalars_list: list[UUID] | None = None) -> None:
            self.rowcount = rowcount
            self._scalars = scalars_list or []

        def scalars(self) -> SimpleNamespace:
            return SimpleNamespace(all=lambda: self._scalars)

    stale_uuid = uuid4()

    class _FakeSession:
        async def execute(self, stmt: object) -> _FakeExecResult:
            sql = str(stmt.compile(dialect=postgresql.dialect()))  # type: ignore[attr-defined]
            executed_sql.append(sql)
            if sql.startswith("SELECT"):
                return _FakeExecResult(scalars_list=[stale_uuid])
            return _FakeExecResult(rowcount=1)

        async def commit(self) -> None:
            return None

    @asynccontextmanager
    async def _session_factory() -> AsyncIterator[_FakeSession]:
        yield _FakeSession()

    job_repo = JobRepository(_session_factory)  # type: ignore[arg-type]
    cache_repo = MediaCacheRepository(_session_factory)  # type: ignore[arg-type]

    await job_repo.purge_job(job_id=stale_uuid)
    orphaned_removed = await job_repo.purge_orphaned_jobs(max_age_seconds=300)
    await cache_repo.purge_by_url_hash(url_hash="abc123")
    cache_removed = await cache_repo.purge_all()

    assert orphaned_removed == 1
    assert cache_removed == 1
    assert any(f"DELETE FROM {MediaItemRow.__tablename__}" in sql for sql in executed_sql)
    assert any(f"DELETE FROM {Job.__tablename__}" in sql for sql in executed_sql)
    assert any(f"DELETE FROM {MediaCache.__tablename__}" in sql for sql in executed_sql)
    assert not any(f"DELETE FROM {User.__tablename__}" in sql for sql in executed_sql)


@pytest.mark.asyncio
async def test_delivery_purges_db_redis_and_temp_files_while_keeping_user_records(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("bot.services.orchestrator.validate_url", AsyncMock(return_value=None))
    redis = _FakeRedisFull()
    db = _ZeroRetentionFakeDB()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    cb_store = RedisCallbackStore(redis)  # type: ignore[arg-type]

    discovery = _sample_discovery()
    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.discover = AsyncMock(return_value=discovery)

    async def _download(req: object, ws_dir: Path, progress_cb: object = None) -> Path:
        _ = (req, progress_cb)
        raw = ws_dir / "raw.mp4"
        raw.write_bytes(b"raw-video")
        return raw

    adapter.download = AsyncMock(side_effect=_download)
    registry = MagicMock()
    registry.resolve.return_value = adapter
    registry.get_by_id.return_value = adapter

    orchestrator = OrchestratorJobService(
        user_repo=db,  # type: ignore[arg-type]
        job_repo=db,  # type: ignore[arg-type]
        queue=queue,
        registry=registry,
        enable_discovery_cache=False,
    )

    job_id_str, _ = await orchestrator.start_discovery(
        user_id=42,
        chat_id=42,
        url="https://example.com/watch?v=zr1",
    )
    token = await cb_store.create_token(
        CallbackPayload(
            user_id=42,
            job_id=job_id_str,
            action="fmt",
            item_index=0,
            format_signature="mp4_720p",
        )
    )
    assert f"cb:{token}" in redis.kv
    assert f"cb_job:{job_id_str}" in redis.sets
    # Discovery caching must stay disabled by default under zero-retention
    assert not any(k.startswith("cache:discovery:") for k in redis.kv)

    await orchestrator.enqueue_processing(
        user_id=42,
        chat_id=42,
        status_message_id=77,
        job_id=job_id_str,
        item_index=0,
        format_signature="mp4_720p",
    )
    task = ProcessingTask.model_validate_json(redis.lists["queue:process"][0])

    async def _proc(req: object, _in: Path, ws: object) -> ProcessedOutput:
        kind = getattr(req, "output_kind", OutputKind.VIDEO_MP4)
        ext = "mp3" if kind == OutputKind.AUDIO_MP3 else "mp4"
        out = ws.safe_path(f"out.{ext}")  # type: ignore[attr-defined]
        out.write_bytes(b"final-media")
        return ProcessedOutput(
            file_path=out,
            output_kind=kind,
            file_size_bytes=128,
            audio_codec="aac",
        )

    processor = MagicMock()
    processor.probe = AsyncMock(return_value=SimpleNamespace(audio_codec="aac"))
    processor.process = AsyncMock(side_effect=_proc)

    bot = MagicMock()
    bot.send_video = AsyncMock(
        return_value=SimpleNamespace(
            message_id=1001,
            video=SimpleNamespace(file_id="tg_v1", file_unique_id="tg_vu1"),
        )
    )
    bot.send_audio = AsyncMock(
        return_value=SimpleNamespace(
            message_id=1002,
            audio=SimpleNamespace(file_id="tg_a1", file_unique_id="tg_au1"),
        )
    )
    two_tier_cache = TwoTierMediaCache(redis_client=redis, repo=db)  # type: ignore[arg-type]
    router = HybridDeliveryRouter(
        transport=AiogramDeliveryTransport(bot),
        cache=two_tier_cache,
        enable_cache_persistence=False,
    )

    # Plant stale cache artifacts tied to the job's url_hash that must also be swept on purge
    actual_url_hash = db.jobs[UUID(job_id_str)].url_hash
    redis.kv[f"cache:discovery:{actual_url_hash}"] = "stale"
    redis.kv[f"cache:fileid:{actual_url_hash}:mp4_720p"] = "stale"
    db.media_cache[(actual_url_hash, "mp4_720p")] = SimpleNamespace(telegram_file_id="old")

    await process_media_task(
        task,
        job_repo=db,  # type: ignore[arg-type]
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
        cache_repo=db,  # type: ignore[arg-type]
    )

    # Zero content/job/file/token retention after delivery (discovery/redirect cache stays warm)
    assert UUID(job_id_str) not in db.jobs
    assert UUID(job_id_str) not in db.media_items
    assert not db.media_cache
    assert f"cb:{token}" not in redis.kv
    assert f"cb_job:{job_id_str}" not in redis.sets
    assert not any(k.startswith("cache:fileid:") for k in redis.kv)
    assert not any(k.startswith("singleflight:") for k in redis.kv)
    assert not (tmp_path / job_id_str).exists()
    assert await redis.scard("active_jobs:user:42") == 0

    # Essential user + rate limit keys remain intact
    assert 42 in db.users
    assert "ratelimit:user:42" in redis.kv


@pytest.mark.asyncio
async def test_failures_cancellations_and_orphan_sweep_purge_everything_except_users(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("bot.services.orchestrator.validate_url", AsyncMock(return_value=None))
    redis = _FakeRedisFull()
    db = _ZeroRetentionFakeDB()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    await db.upsert_user(7)

    # 1. Orchestrator discovery failure purges created job
    failing_adapter = MagicMock()
    failing_adapter.discover = AsyncMock(
        side_effect=MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, "boom")
    )
    failing_registry = MagicMock()
    failing_registry.resolve.return_value = failing_adapter
    orch = OrchestratorJobService(
        user_repo=db,  # type: ignore[arg-type]
        job_repo=db,  # type: ignore[arg-type]
        queue=queue,
        registry=failing_registry,
    )
    with pytest.raises(MediaSaveoError):
        await orch.start_discovery(user_id=7, chat_id=7, url="https://example.com/bad")
    assert not db.jobs
    assert not db.media_items

    # 2. Discovery worker & browser worker errors purge DB + Redis artifacts
    d_jid = uuid4()
    await db.create_job(
        job_id=d_jid,
        user_id=7,
        chat_id=7,
        raw_url_redacted="https://example.com/d",
        normalized_url="https://example.com/d",
        url_hash="d" * 64,
    )
    res_d = await process_discovery_task(
        DiscoveryTask(job_id=str(d_jid), user_id=7, chat_id=7, url="https://example.com/d"),
        registry=failing_registry,
        job_repo=db,  # type: ignore[arg-type]
        queue=queue,
    )
    assert res_d is None
    assert d_jid not in db.jobs

    b_jid = uuid4()
    await db.create_job(
        job_id=b_jid,
        user_id=7,
        chat_id=7,
        raw_url_redacted="https://example.com/b",
        normalized_url="https://example.com/b",
        url_hash="b" * 64,
    )
    browser_adapter = MagicMock()
    browser_adapter.discover = AsyncMock(
        side_effect=MediaSaveoError(ErrorCode.ACCESS_RESTRICTED, "private")
    )
    res_b = await process_browser_discovery_task(
        DiscoveryTask(job_id=str(b_jid), user_id=7, chat_id=7, url="https://example.com/b"),
        adapter=browser_adapter,
        job_repo=db,  # type: ignore[arg-type]
        queue=queue,
    )
    assert res_b is None
    assert b_jid not in db.jobs

    # 3. Processing permanent failure purges DB + Redis + temp workspace
    p_jid = uuid4()
    await db.create_job(
        job_id=p_jid,
        user_id=7,
        chat_id=7,
        raw_url_redacted="https://example.com/p",
        normalized_url="https://example.com/p",
        url_hash="p" * 64,
        provider_id="ytdlp",
        status="QUEUED",
    )
    await db.save_media_items(
        job_id=p_jid,
        items=_sample_discovery("https://example.com/p").items,
        provider_id="ytdlp",
    )
    failing_dl = MagicMock()
    failing_dl.provider_id = "ytdlp"
    failing_dl.download = AsyncMock(
        side_effect=MediaSaveoError(ErrorCode.PROCESSING_FAILED, "network")
    )
    dl_reg = MagicMock()
    dl_reg.get_by_id.return_value = failing_dl

    await process_media_task(
        ProcessingTask(
            job_id=str(p_jid),
            user_id=7,
            chat_id=7,
            status_message_id=9,
            item_index=0,
            format_signature="mp4_720p",
        ),
        job_repo=db,  # type: ignore[arg-type]
        queue=queue,
        registry=dl_reg,
        processor=MagicMock(),
        delivery_router=MagicMock(try_deliver_cached=AsyncMock(return_value=None)),
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
        cache_repo=db,  # type: ignore[arg-type]
    )
    assert p_jid not in db.jobs
    assert p_jid not in db.media_items
    assert not (tmp_path / str(p_jid)).exists()

    # 4. Orphan sweep removes aged DB jobs, expired (>TTL) cache rows & discovery keys,
    #    while preserving valid reusable Telegram file_id cache entries
    orphan_jid = uuid4()
    orphan_job = await db.create_job(
        job_id=orphan_jid,
        user_id=7,
        chat_id=7,
        raw_url_redacted="https://example.com/old",
        normalized_url="https://example.com/old",
        url_hash="o" * 64,
    )
    orphan_job.updated_at = datetime.now(UTC) - timedelta(hours=2)
    db.media_cache[("o" * 64, "mp4_720p")] = SimpleNamespace(
        telegram_file_id="fid_expired",
        last_hit_at=datetime.now(UTC) - timedelta(days=10),
    )
    db.media_cache[("f" * 64, "mp4_720p")] = SimpleNamespace(
        telegram_file_id="fid_fresh",
        last_hit_at=datetime.now(UTC) - timedelta(hours=1),
    )
    redis.kv["cache:discovery:old"] = "{}"
    redis.kv["cache:fileid:fresh:mp4_720p"] = "{}"

    jobs_purged, cache_purged, redis_purged = await purge_orphaned_db_records(
        job_repo=db,  # type: ignore[arg-type]
        cache_repo=db,  # type: ignore[arg-type]
        queue=queue,
        max_age_seconds=1800,
        media_cache_ttl_days=7,
    )
    assert jobs_purged == 1
    assert cache_purged == 1
    assert redis_purged == 1
    assert not db.jobs
    assert ("o" * 64, "mp4_720p") not in db.media_cache
    assert ("f" * 64, "mp4_720p") in db.media_cache
    assert "cache:discovery:old" not in redis.kv
    assert "cache:fileid:fresh:mp4_720p" in redis.kv
    assert 7 in db.users
    assert "ratelimit:user:7" in redis.kv

    # Ensure helper coroutine contract
    assert inspect.iscoroutinefunction(purge_orphaned_db_records)
