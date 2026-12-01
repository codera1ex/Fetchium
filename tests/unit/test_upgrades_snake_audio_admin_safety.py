"""Tests for companion audio, admin alerts/broadcast, clean progress, source & 1-min delete."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiogram.exceptions import TelegramForbiddenError
from aiogram.types import CallbackQuery, Message

from bot.handlers.admin import (
    execute_throttled_broadcast,
    handle_admin_broadcast,
    handle_admin_callback,
    handle_admin_stats,
)
from bot.handlers.start_help import handle_start
from bot.middlewares.auth_admin import AdminOnlyFilter
from bot.ui.progress import ProgressStage, format_progress_text
from core.contracts.media import MediaFormat, OutputKind, ProcessedOutput
from core.delivery.auto_delete import pop_due_autodeletes, schedule_message_autodelete
from core.delivery.router import DeliveryResult
from core.providers.format_normalizer import select_group_auto_format
from core.providers.source_classifier import build_delivery_caption, classify_source
from core.queue.job_queue import ProcessingTask, RedisJobQueue
from workers.cleanup_worker import process_due_autodeletes
from workers.processing_worker import process_media_task


class _FakeZSetRedis:
    def __init__(self) -> None:
        self.zsets: dict[str, dict[str, float]] = {}

    async def zadd(self, key: str, mapping: dict[str, float]) -> int:
        z = self.zsets.setdefault(key, {})
        z.update(mapping)
        return len(mapping)

    async def zrangebyscore(self, key: str, _min_s: str, max_s: float) -> list[str]:
        z = self.zsets.get(key, {})
        return [m for m, score in z.items() if score <= max_s]

    async def zrem(self, key: str, *members: str) -> int:
        z = self.zsets.get(key, {})
        removed = 0
        for m in members:
            if m in z:
                del z[m]
                removed += 1
        return removed


def test_source_classification_and_safety_caption() -> None:
    for url, expected_name in (
        ("https://www.youtube.com/watch?v=abc", "YouTube"),
        ("https://youtu.be/abc", "YouTube"),
        ("https://www.instagram.com/reel/xyz/", "Instagram"),
        ("https://in.pinterest.com/pin/123/", "Pinterest"),
        ("https://pin.it/abc123", "Pinterest"),
    ):
        cls = classify_source(url)
        assert cls.source_name == expected_name
        assert cls.is_core_trusted is True
        assert cls.auto_delete_seconds is None
        cap = build_delivery_caption("My Clip", cls)
        assert expected_name in cap
        assert "1 minute" not in cap

    for url, expected_name in (
        ("https://www.tiktok.com/@user/video/1", "TikTok"),
        ("https://x.com/user/status/1", "X (Twitter)"),
        ("https://dailymotion.com/video/x1", "Dailymotion"),
    ):
        cls = classify_source(url)
        assert cls.source_name == expected_name
        assert cls.is_core_trusted is False
        assert cls.auto_delete_seconds == 60
        cap = build_delivery_caption("External Clip", cls)
        assert expected_name in cap
        assert "1 minute" in cap
        assert "YouTube, Instagram, and Pinterest" in cap


@pytest.mark.asyncio
async def test_autodelete_schedule_and_cleanup_worker() -> None:
    redis = _FakeZSetRedis()
    await schedule_message_autodelete(
        redis,  # type: ignore[arg-type]
        chat_id=100,
        message_id=501,
        delay_seconds=60,
        now_ts=1000.0,
    )
    assert await pop_due_autodeletes(redis, now_ts=1050.0) == []  # type: ignore[arg-type]

    # Fast-forward past 60s -> cleanup deletes message
    due_bot = MagicMock()
    due_bot.delete_message = AsyncMock()
    # Re-test directly with pop_due_autodeletes via time mock or direct pop
    due = await pop_due_autodeletes(redis, now_ts=1061.0)  # type: ignore[arg-type]
    assert len(due) == 1
    assert due[0].message_id == 501

    await schedule_message_autodelete(
        redis,  # type: ignore[arg-type]
        chat_id=100,
        message_id=502,
        delay_seconds=0,
        now_ts=1000.0,
    )
    deleted = await process_due_autodeletes(due_bot, redis)  # type: ignore[arg-type]
    assert deleted == 1
    due_bot.delete_message.assert_awaited_once_with(chat_id=100, message_id=502)


@pytest.mark.asyncio
async def test_processing_worker_companion_audio_and_safety_autodelete(tmp_path: Path) -> None:
    class _WorkerRedis(_FakeZSetRedis):
        def __init__(self) -> None:
            super().__init__()
            self.sets: dict[str, set[str]] = {}
            self.kv: dict[str, str] = {}

        async def get(self, k: str) -> str | None:
            return self.kv.get(k)

        async def srem(self, k: str, v: str) -> int:
            self.sets.get(k, set()).discard(v)
            return 1

        async def publish(self, _ch: str, _msg: str) -> int:
            return 1

    fake_redis = _WorkerRedis()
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
        user_id=20,
        normalized_url="https://tiktok.com/@u/video/99",
        url_hash="t" * 64,
        provider_id="ytdlp",
        media_items=[
            SimpleNamespace(
                item_index=0,
                title="Dance Clip",
                source_media_url="https://tiktok.com/@u/video/99",
                available_formats={"formats": [fmt.model_dump(mode="json")]},
            )
        ],
    )

    job_repo = MagicMock()
    job_repo.get_owned_job = AsyncMock(return_value=job_obj)
    job_repo.update_status = AsyncMock()

    async def _fake_download(_req: object, ws_dir: Path, progress_cb: object = None) -> Path:
        _ = progress_cb
        p = ws_dir / "video.mp4"
        p.write_bytes(b"video")
        return p

    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.download = AsyncMock(side_effect=_fake_download)
    registry = MagicMock()
    registry.get_by_id.return_value = adapter

    async def _fake_process(req: object, _in: Path, ws: object) -> ProcessedOutput:
        kind = getattr(req, "output_kind", OutputKind.VIDEO_MP4)
        ext = "mp3" if kind == OutputKind.AUDIO_MP3 else "mp4"
        out_p = ws.safe_path(f"out.{ext}")  # type: ignore[attr-defined]
        out_p.write_bytes(b"media")
        return ProcessedOutput(file_path=out_p, output_kind=kind, file_size_bytes=1234)

    processor = MagicMock()
    processor.probe = AsyncMock(return_value=SimpleNamespace(audio_codec="aac"))
    processor.process = AsyncMock(side_effect=_fake_process)

    delivery_router = MagicMock()
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    delivery_router.deliver_file = AsyncMock(
        side_effect=[
            DeliveryResult(
                via="bot_api",
                telegram_file_id="v_fid",
                telegram_file_unique_id="v_u",
                delivered_message_ids=(801,),
            ),
            DeliveryResult(
                via="bot_api",
                telegram_file_id="a_fid",
                telegram_file_unique_id="a_u",
                delivered_message_ids=(802,),
            ),
        ]
    )

    task = ProcessingTask(
        job_id=str(job_uuid),
        user_id=20,
        chat_id=20,
        status_message_id=700,
        item_index=0,
        format_signature="mp4_720p",
    )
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

    # Video + companion MP3 both delivered with TikTok source & 1-min safety note
    assert delivery_router.deliver_file.await_count == 2
    vid_cap = delivery_router.deliver_file.call_args_list[0].kwargs["caption"]
    aud_cap = delivery_router.deliver_file.call_args_list[1].kwargs["caption"]
    assert "TikTok" in vid_cap and "1 minute" in vid_cap
    assert "TikTok" in aud_cap and "1 minute" in aud_cap
    # Both message IDs scheduled in Redis autodelete ZSET
    assert len(fake_redis.zsets["autodelete:messages"]) == 2
    assert not (tmp_path / str(job_uuid)).exists()


def test_clean_concise_progress_message_without_snake_game() -> None:
    rendered = format_progress_text(
        stage=ProgressStage.DOWNLOADING,
        title="Test <Video>",
        percent=42.0,
        detail="4.2 MB downloaded",
    )
    assert "Mini-Snake" not in rendered
    assert "Test &lt;Video&gt;" in rendered
    assert "Downloading" in rendered
    assert "42%" in rendered
    assert "4.2 MB downloaded" in rendered


@pytest.mark.asyncio
async def test_admin_start_alert_rbac_stats_and_broadcast_confirmation() -> None:
    # 1. Start alert sends non-sensitive summary to admin_alert_chat_id
    bot = MagicMock()
    bot.send_message = AsyncMock()
    settings = SimpleNamespace(
        admin_alert_chat_id=999,
        admin_user_ids=[999],
        sticker_welcome_id=None,
    )
    user_repo = MagicMock()
    user_repo.upsert_user = AsyncMock()
    user_repo.count_users = AsyncMock(return_value=3)
    user_repo.list_broadcast_user_ids = AsyncMock(return_value=[1, 2, 3])

    start_msg = MagicMock(spec=Message)
    start_msg.from_user = SimpleNamespace(id=123, first_name="Alice", username="alice_tg")
    start_msg.chat = SimpleNamespace(id=123, type="private")
    start_msg.bot = bot
    start_msg.answer = AsyncMock()
    start_msg.answer_photo = AsyncMock()

    await handle_start(
        start_msg,
        settings=settings,
        user_repo=user_repo,
    )
    user_repo.upsert_user.assert_awaited_once_with(123, username="alice_tg")
    alert_kwargs = bot.send_message.call_args.kwargs
    assert alert_kwargs["chat_id"] == 999
    assert "123" in alert_kwargs["text"]
    assert "Alice" in alert_kwargs["text"]

    # 2. Non-admin cannot pass AdminOnlyFilter
    flt = AdminOnlyFilter()
    non_admin = MagicMock(spec=Message)
    non_admin.from_user = SimpleNamespace(id=123)
    assert await flt(non_admin, admin_user_ids=[999]) is False

    # 3. /stats includes users and recent errors
    admin_repo = MagicMock()
    admin_repo.get_stats_24h = AsyncMock(
        return_value={
            "total_users": 3,
            "total_jobs_24h": 10,
            "completed_jobs_24h": 8,
            "cache_hits_24h": 4,
            "failed_jobs_24h": 2,
            "active_jobs": 1,
            "cached_entries": 20,
        }
    )
    admin_repo.list_recent_errors = AsyncMock(
        return_value=[SimpleNamespace(error_code="ACCESS_RESTRICTED")]
    )
    admin_repo.record_audit_log = AsyncMock()

    admin_msg = MagicMock(spec=Message)
    admin_msg.from_user = SimpleNamespace(id=999)
    admin_msg.answer = AsyncMock()
    await handle_admin_stats(admin_msg, admin_repo=admin_repo)
    stats_html = admin_msg.answer.call_args.args[0]
    assert "Users: <b>3</b>" in stats_html
    assert "ACCESS_RESTRICTED" in stats_html

    # 4. /broadcast requires explicit confirmation before sending
    admin_msg.text = "/broadcast Hello <everyone>!"
    await handle_admin_broadcast(admin_msg, user_repo=user_repo, redis_client=None)
    confirm_markup = admin_msg.answer.call_args.kwargs["reply_markup"]
    confirm_cb_data = confirm_markup.inline_keyboard[0][0].callback_data
    assert confirm_cb_data.startswith("adm:bc_ok:")

    # Confirm triggers throttled delivery with blocked/skipped handling
    bc_bot = MagicMock()
    bc_bot.send_message = AsyncMock(
        side_effect=[
            None,
            TelegramForbiddenError(method=MagicMock(), message="Forbidden: bot was blocked"),
            None,
        ]
    )
    cb = MagicMock(spec=CallbackQuery)
    cb.data = confirm_cb_data
    cb.from_user = SimpleNamespace(id=999)
    cb.bot = bc_bot
    cb.message = MagicMock(spec=Message)
    cb.message.edit_text = AsyncMock()
    cb.answer = AsyncMock()

    await handle_admin_callback(
        cb,
        admin_repo=admin_repo,
        user_repo=user_repo,
        redis_client=None,
    )
    final_text = cb.message.edit_text.call_args.args[0]
    assert "Sent: <b>2</b>" in final_text
    assert "Blocked/Skipped: <b>1</b>" in final_text
    assert "Failed: <b>0</b>" in final_text

    # Direct helper smoke test
    s, b, f = await execute_throttled_broadcast(
        bot=bc_bot,
        user_ids=[],
        text="Empty",
        batch_delay_seconds=0.0,
    )
    assert (s, b, f) == (0, 0, 0)


def test_select_group_auto_format_fallback_behavior() -> None:
    fmt_1080 = MediaFormat(
        format_id="137+140",
        format_signature="mp4_1080p",
        label="1080p",
        ext="mp4",
        height=1080,
    )
    fmt_480 = MediaFormat(
        format_id="135+140",
        format_signature="mp4_480p",
        label="480p",
        ext="mp4",
        height=480,
    )
    # No 720p available -> picks 480p (best <= 720p)
    assert select_group_auto_format([fmt_1080, fmt_480]) == fmt_480
    # Only 1080p available -> falls back cleanly to 1080p
    assert select_group_auto_format([fmt_1080]) == fmt_1080


@pytest.mark.asyncio
async def test_worker_missing_job_emits_failed_instead_of_stalling_at_zero(tmp_path: Path) -> None:
    class _PubRedis:
        def __init__(self) -> None:
            self.events: list[str] = []

        async def get(self, _k: str) -> str | None:
            return None

        async def srem(self, _k: str, _v: str) -> int:
            return 1

        async def publish(self, _ch: str, msg: str) -> int:
            self.events.append(msg)
            return 1

    r = _PubRedis()
    queue = RedisJobQueue(r)  # type: ignore[arg-type]
    repo = MagicMock()
    repo.get_owned_job = AsyncMock(return_value=None)

    await process_media_task(
        ProcessingTask(
            job_id=str(uuid4()),
            user_id=9,
            chat_id=9,
            status_message_id=100,
            item_index=0,
            format_signature="mp4_720p",
        ),
        job_repo=repo,
        queue=queue,
        registry=MagicMock(),
        processor=MagicMock(),
        delivery_router=MagicMock(),
        temp_root=tmp_path,
        max_file_size_bytes=2_000_000_000,
    )
    assert any('"stage":"Failed"' in ev for ev in r.events)
