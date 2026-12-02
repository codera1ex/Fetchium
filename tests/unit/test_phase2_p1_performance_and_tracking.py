"""Unit & integration tests for Phase 2 P1 performance, cache, & tracking fixes."""

import asyncio
import os
import time
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError
from aiogram.filters import CommandObject
from aiogram.types import FSInputFile, Message

from bot.handlers.start_help import (
    _WELCOME_BANNER_FILE_ID_CACHE,
    handle_start,
)
from bot.handlers.status import handle_cancel, handle_status
from bot.handlers.urls import handle_url_message
from bot.main import _progress_listener
from bot.services.callback_store import InMemoryCallbackStore
from bot.services.orchestrator import OrchestratorJobService
from core.cache.media_cache import CachedMediaEntry, TwoTierMediaCache
from core.config import Settings
from core.contracts.media import (
    MediaFormat,
    OutputKind,
    ProcessingRequest,
)
from core.delivery.auto_delete import (
    AUTODELETE_ZSET_KEY,
    AutoDeleteEntry,
    schedule_message_autodelete,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import FFmpegProcessor, default_subprocess_runner
from core.providers.terabox_provider import TeraboxProvider
from core.providers.ytdlp_adapter import YtDlpAdapter, is_transient_range_or_conn_error
from core.queue.job_queue import (
    CANCEL_MARKUP_KEY_PREFIX,
    ProcessingTask,
    ProgressEvent,
    RedisJobQueue,
)
from database.repositories.referral_repo import ReferralOutcome, ReferralRepository
from workers.cleanup_worker import (
    process_due_autodeletes,
    purge_orphaned_db_records,
    reap_orphaned_workspaces,
)
from workers.processing_worker import process_media_task


class _Phase2Redis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.expiry: dict[str, int] = {}
        self.sets: dict[str, set[str]] = {}
        self.lists: dict[str, list[str]] = {}
        self.zset: dict[str, float] = {}
        self.published: list[str] = []

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool | None:
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        if ex is not None:
            self.expiry[key] = ex
        return True

    async def setex(self, key: str, ttl: int, value: str) -> bool:
        self.kv[key] = value
        self.expiry[key] = ttl
        return True

    async def delete(self, *keys: str) -> int:
        cnt = 0
        for key in keys:
            if key in self.kv:
                del self.kv[key]
                cnt += 1
        return cnt

    async def expire(self, key: str, ttl: int) -> bool:
        self.expiry[key] = ttl
        return True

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

    async def publish(self, _channel: str, msg: str) -> int:
        self.published.append(msg)
        return 1

    async def scan_iter(self, match: str = "*") -> AsyncIterator[str]:
        prefix = match.rstrip("*")
        for key in list(self.kv.keys()):
            if key.startswith(prefix):
                yield key

    async def zadd(self, _key: str, mapping: dict[str, float]) -> int:
        added = 0
        for member, score in mapping.items():
            if member not in self.zset:
                added += 1
            self.zset[member] = score
        return added

    async def zrangebyscore(self, _key: str, _min: object, max_score: object) -> list[str]:
        bound = float("inf") if str(max_score) in {"inf", "+inf"} else float(max_score)  # type: ignore[arg-type]
        return [m for m, sc in sorted(self.zset.items(), key=lambda kv: kv[1]) if sc <= bound]

    async def zrem(self, _key: str, *members: str) -> int:
        removed = 0
        for m in members:
            if m in self.zset:
                del self.zset[m]
                removed += 1
        return removed


def _make_settings(**overrides: object) -> Settings:
    defaults: dict[str, object] = {
        "bot_token": "123456:TEST_TOKEN",
        "database_url": "postgresql+asyncpg://user:pass@localhost/db",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 1. BUG-001 & PERF-001 — Preserve reusable file_id cache with configurable TTL
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bug001_perf001_cleanup_reaps_disk_while_preserving_file_id_cache(
    tmp_path: Path,
) -> None:
    settings = _make_settings(media_cache_ttl_days=14)
    assert settings.media_cache_ttl_days == 14
    assert _make_settings().media_cache_ttl_days == 7

    redis = _Phase2Redis()
    cache = TwoTierMediaCache(
        redis_client=redis,  # type: ignore[arg-type]
        repo=None,
        ttl_seconds=settings.media_cache_ttl_days * 86_400,
    )
    await cache.put(
        url_hash="a" * 64,
        format_signature="mp4_720p",
        entry=CachedMediaEntry(
            telegram_file_id="BAAC_REUSABLE_1",
            telegram_file_unique_id="uniq_1",
            media_type="video_mp4",
            file_size_bytes=12345,
            duration_seconds=15,
        ),
    )
    assert redis.expiry[f"cache:fileid:{'a' * 64}:mp4_720p"] == 14 * 86_400
    redis.kv["cache:discovery:stale_disc"] = "{}"

    # Disk cleanup deletes expired temp workspace
    stale_ws = tmp_path / "expired_job"
    stale_ws.mkdir()
    (stale_ws / "temp.part").write_bytes(b"stale")
    old_ts = time.time() - 7200
    os.utime(stale_ws / "temp.part", (old_ts, old_ts))
    os.utime(stale_ws, (old_ts, old_ts))
    assert reap_orphaned_workspaces(tmp_path, ttl_seconds=1800) == 1
    assert not stale_ws.exists()

    job_repo = MagicMock()
    job_repo.purge_orphaned_jobs = AsyncMock(return_value=1)
    cache_repo = MagicMock()
    cache_repo.purge_expired_entries = AsyncMock(return_value=2)
    cache_repo.purge_all = AsyncMock(side_effect=AssertionError("Must NOT blanket wipe cache!"))

    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    jobs_p, cache_p, redis_p = await purge_orphaned_db_records(
        job_repo=job_repo,
        cache_repo=cache_repo,
        queue=queue,
        max_age_seconds=1800,
        media_cache_ttl_days=settings.media_cache_ttl_days,
    )
    assert (jobs_p, cache_p, redis_p) == (1, 2, 1)
    cache_repo.purge_expired_entries.assert_awaited_once_with(ttl_days=14)
    cache_repo.purge_all.assert_not_awaited()
    assert f"cache:fileid:{'a' * 64}:mp4_720p" in redis.kv
    assert "cache:discovery:stale_disc" not in redis.kv


# ---------------------------------------------------------------------------
# 2. BUG-012 & PERF-004 — TeraBox single-dlink resolution & safe auto-delete
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bug012_perf004_terabox_single_dlink_and_pooled_client(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_url",
        AsyncMock(
            side_effect=lambda u, **_kw: SimpleNamespace(
                url=u,
                hostname="1024terabox.com",
                port=443,
                pinned_ip="93.184.216.34",
            )
        ),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_redirect_hop",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.verify_pinned_ip",
        AsyncMock(return_value="93.184.216.34"),
    )

    dlink_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/api/shorturlinfo" in url_str:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "shareid": 10,
                    "uk": 20,
                    "sign": "s",
                    "timestamp": 123,
                    "list": [
                        {
                            "fs_id": i,
                            "isdir": 0,
                            "server_filename": f"clip_{i}.mp4",
                            "size": 100,
                            "dlink": "",
                        }
                        for i in range(1, 6)
                    ],
                },
            )
        if "/share/download" in url_str:
            fid = request.url.params.get("fidlist", "")
            dlink_calls.append(fid)
            clean_fid = fid.strip("[]")
            return httpx.Response(
                200,
                json={"errno": 0, "dlink": f"https://d.1024terabox.com/file/{clean_fid}.mp4"},
            )
        if "d.1024terabox.com/file/" in url_str:
            return httpx.Response(
                200,
                headers={"content-type": "video/mp4", "content-length": "8"},
                content=b"MP4BYTES",
            )
        return httpx.Response(200, text="<html>ok</html>")

    pooled_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = TeraboxProvider(operator_terabox_cookie="ndus=tb_tok")
    monkeypatch.setattr(provider, "_create_managed_client", lambda **_kw: pooled_client)

    fmt = MediaFormat(
        format_id="22",
        format_signature="auto_720p_50mb",
        label="Auto",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    req = ProcessingRequest(
        job_id="tb-direct-1",
        provider_id="terabox",
        source_url="https://1024terabox.com/s/1folder",
        selected_format=fmt,
        output_kind=OutputKind.VIDEO_MP4,
    )
    out = await provider.download(req, tmp_path)
    assert out.exists()
    # Direct download resolved ONLY 1 file's dlink instead of all 5!
    assert len(dlink_calls) == 1

    # Pooled client is reused on subsequent calls & closed cleanly on aclose()
    assert await provider._acquire_shared_client() is pooled_client
    await provider.aclose()
    assert pooled_client.is_closed


@pytest.mark.asyncio
async def test_bug012_perf004_safe_autodelete_keeps_transient_failures_acks_terminal() -> None:
    redis = _Phase2Redis()
    await schedule_message_autodelete(
        redis,  # type: ignore[arg-type]
        chat_id=10,
        message_id=101,
        delay_seconds=0,
        now_ts=1000.0,
    )
    await schedule_message_autodelete(
        redis,  # type: ignore[arg-type]
        chat_id=10,
        message_id=102,
        delay_seconds=0,
        now_ts=1000.0,
    )
    await schedule_message_autodelete(
        redis,  # type: ignore[arg-type]
        chat_id=10,
        message_id=103,
        delay_seconds=0,
        now_ts=1000.0,
    )

    bot = MagicMock()

    async def fake_delete(*, chat_id: int, message_id: int) -> None:
        _ = chat_id
        if message_id == 101:
            return
        if message_id == 102:
            raise TelegramNetworkError(method=MagicMock(), message="Temporary timeout")
        raise TelegramBadRequest(
            method=MagicMock(), message="Bad Request: message to delete not found"
        )

    bot.delete_message = AsyncMock(side_effect=fake_delete)
    deleted = await process_due_autodeletes(bot, redis)  # type: ignore[arg-type]
    assert deleted == 1
    # 101 succeeded (removed), 103 terminal not-found (removed), 102 transient error (preserved!)
    remaining = [AutoDeleteEntry.model_validate_json(raw).message_id for raw in redis.zset]
    assert remaining == [102]
    assert AUTODELETE_ZSET_KEY


# ---------------------------------------------------------------------------
# 3. PERF-002 — Cached /start Banner file_id & Non-Blocking Welcome Alerts
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_perf002_start_banner_file_id_cached_invalidated_and_alerts_nonblocking() -> None:
    _WELCOME_BANNER_FILE_ID_CACHE.clear()
    redis = _Phase2Redis()

    bot = MagicMock()
    bot.id = 424242

    async def slow_send_message(**_kwargs: object) -> None:
        await asyncio.sleep(0.25)

    bot.send_message = AsyncMock(side_effect=slow_send_message)
    settings = _make_settings(admin_alert_chat_id=999, admin_user_ids=[999])

    referral_repo = MagicMock(spec=ReferralRepository)
    referral_repo.register_start_and_apply_referral = AsyncMock(
        return_value=ReferralOutcome(
            credited=True,
            is_new_user=True,
            status="credited",
            referrer_id=777,
            stars_awarded=2,
            new_referrer_balance=2,
            new_referrer_count=1,
            referrer_name="Ref",
            referred_name="New",
        )
    )

    msg1 = MagicMock(spec=Message)
    msg1.from_user = SimpleNamespace(id=601, first_name="U1", username="u1")
    msg1.chat = SimpleNamespace(id=601, type="private", title=None, username=None)
    msg1.text = "/start ref_777"
    msg1.bot = bot
    msg1.answer = AsyncMock()
    msg1.answer_photo = AsyncMock(
        return_value=SimpleNamespace(photo=[SimpleNamespace(file_id="AgAC_BANNER_FID_1")])
    )

    t0 = time.perf_counter()
    await handle_start(
        msg1,
        command=CommandObject(prefix="/", command="start", args="ref_777"),
        settings=settings,
        referral_repo=referral_repo,
        redis_client=redis,  # type: ignore[arg-type]
    )
    elapsed = time.perf_counter() - t0
    # 0.25s slow referral/admin notifications must NOT block welcome delivery!
    assert elapsed < 0.15
    assert isinstance(msg1.answer_photo.call_args.kwargs["photo"], FSInputFile)

    # 2nd /start uses cached file_id string (zero disk upload)
    msg2 = MagicMock(spec=Message)
    msg2.from_user = SimpleNamespace(id=602, first_name="U2", username="u2")
    msg2.chat = SimpleNamespace(id=602, type="private", title=None, username=None)
    msg2.text = "/start"
    msg2.bot = bot
    msg2.answer = AsyncMock()
    msg2.answer_photo = AsyncMock()
    await handle_start(msg2, redis_client=redis)  # type: ignore[arg-type]
    assert msg2.answer_photo.call_args.kwargs["photo"] == "AgAC_BANNER_FID_1"

    # 3rd /start if Telegram rejects cached file_id -> invalidate & fallback to disk upload
    msg3 = MagicMock(spec=Message)
    msg3.from_user = SimpleNamespace(id=603, first_name="U3", username="u3")
    msg3.chat = SimpleNamespace(id=603, type="private", title=None, username=None)
    msg3.text = "/start"
    msg3.bot = bot
    msg3.answer = AsyncMock()
    msg3.answer_photo = AsyncMock(
        side_effect=[
            TelegramBadRequest(method=MagicMock(), message="Bad Request: wrong file identifier"),
            SimpleNamespace(photo=[SimpleNamespace(file_id="AgAC_BANNER_FID_2")]),
        ]
    )
    await handle_start(msg3, redis_client=redis)  # type: ignore[arg-type]
    assert msg3.answer_photo.await_count == 2
    assert msg3.answer_photo.call_args_list[0].kwargs["photo"] == "AgAC_BANNER_FID_1"
    assert isinstance(msg3.answer_photo.call_args_list[1].kwargs["photo"], FSInputFile)
    assert "AgAC_BANNER_FID_2" in redis.kv.values()


# ---------------------------------------------------------------------------
# 4. BUG-006/008/009 & REL-002 — Direct Tracking, Cancel Button Race & Timeouts
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bug006_direct_mode_status_jobs_and_cancel_tracking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("bot.services.orchestrator.validate_url", AsyncMock(return_value=None))
    redis = _Phase2Redis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    user_repo = MagicMock()
    user_repo.upsert_user = AsyncMock()
    job_repo = MagicMock()
    job_repo.list_active_user_jobs = AsyncMock(return_value=[])
    job_repo.get_owned_job = AsyncMock(return_value=None)
    job_repo.create_job = AsyncMock()
    job_repo.update_status = AsyncMock()
    job_repo.purge_job = AsyncMock()

    orchestrator = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue,
        registry=MagicMock(),
    )
    cb_store = InMemoryCallbackStore()

    intake_msg = MagicMock(spec=Message)
    intake_msg.text = "https://example.com/direct-clip"
    intake_msg.from_user = SimpleNamespace(id=3001)
    intake_msg.chat = SimpleNamespace(id=3001, type="private", title=None, username=None)
    intake_msg.bot = None
    status_msg = MagicMock(spec=Message)
    status_msg.message_id = 88
    status_msg.edit_reply_markup = AsyncMock()
    intake_msg.answer = AsyncMock(return_value=status_msg)

    await handle_url_message(
        intake_msg,
        job_service=orchestrator,
        callback_store=cb_store,
        redis_client=redis,  # type: ignore[arg-type]
    )
    assert "Please wait" in intake_msg.answer.call_args.args[0]
    status_msg.edit_reply_markup.assert_not_awaited()

    # /status lists the active direct-mode download
    status_cmd = MagicMock(spec=Message)
    status_cmd.from_user = SimpleNamespace(id=3001)
    status_cmd.answer = AsyncMock()
    await handle_status(status_cmd, job_service=orchestrator)
    status_text = status_cmd.answer.call_args.args[0]
    assert "Active Jobs" in status_text
    assert "direct-clip" in status_text

    # /cancel cancels active direct-mode job
    cancel_cmd = MagicMock(spec=Message)
    cancel_cmd.from_user = SimpleNamespace(id=3001)
    cancel_cmd.answer = AsyncMock()
    await handle_cancel(cancel_cmd, job_service=orchestrator)
    assert "Cancelled 1 active job" in cancel_cmd.answer.call_args.args[0]

    # /status is empty after cancel
    status_cmd.answer.reset_mock()
    await handle_status(status_cmd, job_service=orchestrator)
    assert "No active jobs" in status_cmd.answer.call_args.args[0]


@pytest.mark.asyncio
async def test_bug008_progress_listener_skips_intermediate_edits_and_finalizes() -> None:
    redis = _Phase2Redis()
    redis.kv[f"{CANCEL_MARKUP_KEY_PREFIX}job-btn-1"] = "cb:cancel_tok_1"

    events = [
        {
            "type": "message",
            "data": ProgressEvent(
                job_id="job-btn-1",
                chat_id=10,
                message_id=20,
                stage="Downloading",
                percent=25.0,
            ).model_dump_json(),
        },
        {
            "type": "message",
            "data": ProgressEvent(
                job_id="job-btn-1",
                chat_id=10,
                message_id=20,
                stage="Uploading",
                percent=80.0,
            ).model_dump_json(),
        },
        {
            "type": "message",
            "data": ProgressEvent(
                job_id="job-btn-1",
                chat_id=10,
                message_id=20,
                stage="Failed",
                detail="Upstream error",
                completed=True,
            ).model_dump_json(),
        },
    ]

    class _FakePubSub:
        async def subscribe(self, _ch: str) -> None:
            return None

        async def listen(self) -> AsyncIterator[dict[str, object]]:
            for item in events:
                yield item
            raise asyncio.CancelledError

        async def unsubscribe(self, _ch: str) -> None:
            return None

        async def aclose(self) -> None:
            return None

    fake_redis = MagicMock()
    fake_redis.get = AsyncMock(side_effect=redis.get)
    fake_redis.pubsub.return_value = _FakePubSub()
    bot = MagicMock()
    bot.edit_message_text = AsyncMock()

    with pytest.raises(asyncio.CancelledError):
        await _progress_listener(bot=bot, redis_client=fake_redis, min_interval_seconds=0.0)

    # Zero edits for intermediate progress events; only terminal Failed card is edited
    assert bot.edit_message_text.await_count == 1
    assert "Upstream error" in bot.edit_message_text.call_args_list[0].kwargs["text"]
    assert "reply_markup" not in bot.edit_message_text.call_args_list[0].kwargs


@pytest.mark.asyncio
async def test_bug009_rel002_hard_timeout_does_not_retry_and_cleans_workspace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert is_transient_range_or_conn_error(TimeoutError("hard timeout")) is False
    assert is_transient_range_or_conn_error(ConnectionResetError("reset")) is True

    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    attempts = 0

    def slow_download_sync(self: YtDlpAdapter, _url: str, _opts: dict[str, object]) -> Path:
        nonlocal attempts
        _ = self
        attempts += 1
        (tmp_path / "slow.part").write_bytes(b"partial")
        time.sleep(0.3)
        return tmp_path / "slow.mp4"

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", slow_download_sync)
    adapter = YtDlpAdapter(download_timeout_seconds=0.05)  # type: ignore[arg-type]
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    req = ProcessingRequest(
        job_id="j-to",
        provider_id="ytdlp",
        source_url="https://example.com/slow",
        selected_format=fmt,
        output_kind=OutputKind.VIDEO_MP4,
    )
    with pytest.raises(MediaSaveoError) as to_exc:
        await adapter.download(req, tmp_path)
    assert to_exc.value.code == ErrorCode.JOB_TIMEOUT
    assert attempts == 1
    assert not (tmp_path / "slow.part").exists()

    # Worker marks terminal TIMED_OUT status and purges temp workspace + active metadata
    redis = _Phase2Redis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    job_repo = MagicMock()
    job_repo.update_status = AsyncMock()
    job_repo.purge_job = AsyncMock()
    to_adapter = MagicMock()
    to_adapter.provider_id = "ytdlp"
    to_adapter.download = AsyncMock(side_effect=MediaSaveoError(ErrorCode.JOB_TIMEOUT, "timed out"))
    registry = MagicMock()
    registry.resolve.return_value = to_adapter

    task_id = "00000000-0000-0000-0000-000000000999"
    await queue.register_active_job(
        job_id=task_id,
        user_id=42,
        chat_id=42,
        title="slow",
    )
    await process_media_task(
        ProcessingTask(
            job_id=task_id,
            user_id=42,
            chat_id=42,
            status_message_id=55,
            item_index=0,
            format_signature="mp4_720p",
            direct_mode=True,
            source_url="https://example.com/slow",
            enqueued_at=time.time(),
        ),
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        processor=FFmpegProcessor(),
        delivery_router=MagicMock(),
        temp_root=tmp_path,
        max_file_size_bytes=50 * 1024 * 1024,
    )
    job_repo.update_status.assert_awaited()
    assert job_repo.update_status.call_args.kwargs["status"] == "TIMED_OUT"
    assert not (tmp_path / task_id).exists()
    assert await queue.get_active_job_meta(task_id) is None

    # Subprocess cancellation terminates child process cleanly
    killed = False

    class _FakeProc:
        returncode = None

        async def communicate(self) -> tuple[bytes, bytes]:
            await asyncio.sleep(5)
            return b"", b""

        def kill(self) -> None:
            nonlocal killed
            killed = True

        async def wait(self) -> int:
            return -9

    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=_FakeProc()))
    runner_task = asyncio.create_task(default_subprocess_runner(["ffmpeg", "-version"], 30))
    await asyncio.sleep(0.02)
    runner_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner_task
    assert killed is True
