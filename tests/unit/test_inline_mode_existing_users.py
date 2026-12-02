"""Unit tests for Inline Mode (existing-user gate, cached fast path, ChosenInlineResult)."""

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiogram.exceptions import TelegramBadRequest
from aiogram.types import (
    ChosenInlineResult,
    InlineQuery,
    InlineQueryResultArticle,
    InlineQueryResultCachedAudio,
    InlineQueryResultCachedDocument,
    InlineQueryResultCachedPhoto,
    InlineQueryResultCachedVideo,
    InlineQueryResultsButton,
    InputMediaVideo,
)

from bot.handlers.inline import handle_chosen_inline_result, handle_inline_query
from bot.main import _progress_listener
from bot.services.orchestrator import OrchestratorJobService
from core.cache.media_cache import CachedMediaEntry, TwoTierMediaCache
from core.config import Settings
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessedOutput,
)
from core.queue.job_queue import (
    PROCESSING_QUEUE_KEY,
    ProcessingTask,
    ProgressEvent,
    RedisJobQueue,
)
from core.security.url_normalizer import normalize_url
from workers.processing_worker import process_media_task


class _MemRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.lists: dict[str, list[str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.published: list[tuple[str, str]] = []

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool:
        _ = ex
        if nx and key in self.kv:
            return False
        self.kv[key] = str(value)
        return True

    async def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            if key in self.kv:
                del self.kv[key]
                deleted += 1
        return deleted

    async def eval(self, _script: str, _numkeys: int, *args: object) -> int:
        if len(args) >= 2 and str(args[0]).startswith("active_jobs:user:"):
            s = self.sets.setdefault(str(args[0]), set())
            max_conc = int(str(args[2]))
            if len(s) >= max_conc:
                return 0
            s.add(str(args[1]))
            return 1
        return 1

    async def lpush(self, key: str, value: str) -> int:
        lst = self.lists.setdefault(key, [])
        lst.insert(0, value)
        return len(lst)

    async def publish(self, channel: str, payload: str) -> int:
        self.published.append((channel, payload))
        return 1

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def sadd(self, key: str, member: str) -> int:
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.add(member)
        return len(s) - before

    async def expire(self, key: str, ttl: int) -> bool:
        _ = (key, ttl)
        return True

    async def llen(self, key: str) -> int:
        return len(self.lists.get(key, []))

    async def srem(self, key: str, member: str) -> int:
        s = self.sets.get(key)
        if s and member in s:
            s.remove(member)
            return 1
        return 0


def test_inline_dump_chat_id_setting_optional_and_blank_safe() -> None:
    s_blank = Settings(bot_token="123456:ABCDEF", inline_dump_chat_id="")  # type: ignore[arg-type]
    assert s_blank.inline_dump_chat_id is None

    s_set = Settings(bot_token="123456:ABCDEF", inline_dump_chat_id=-1001234567890)  # type: ignore[arg-type]
    assert s_set.inline_dump_chat_id == -1001234567890


@pytest.mark.asyncio
async def test_inline_query_existing_user_gate_blocks_unregistered_and_banned() -> None:
    user_repo = MagicMock()
    user_repo.get_user = AsyncMock(return_value=None)

    iq_new = MagicMock(spec=InlineQuery)
    iq_new.from_user = SimpleNamespace(id=1001)
    iq_new.query = "https://example.com/video"
    iq_new.answer = AsyncMock()

    await handle_inline_query(
        iq_new,
        user_repo=user_repo,
        bot_username="MediaSaveoBot",
    )
    iq_new.answer.assert_awaited_once()
    call_kwargs = iq_new.answer.call_args.kwargs
    assert call_kwargs["results"] == []
    assert call_kwargs["is_personal"] is True
    btn = call_kwargs["button"]
    assert isinstance(btn, InlineQueryResultsButton)
    assert btn.text == "Start @MediaSaveoBot first"
    assert btn.start_parameter == "inline_auth"

    # Banned user gets empty results without link processing
    user_repo.get_user = AsyncMock(
        return_value=SimpleNamespace(telegram_user_id=1002, is_banned=True)
    )
    iq_banned = MagicMock(spec=InlineQuery)
    iq_banned.from_user = SimpleNamespace(id=1002)
    iq_banned.query = "https://example.com/video"
    iq_banned.answer = AsyncMock()
    await handle_inline_query(iq_banned, user_repo=user_repo, bot_username="MediaSaveoBot")
    assert iq_banned.answer.call_args.kwargs["results"] == []
    assert "button" not in iq_banned.answer.call_args.kwargs


@pytest.mark.asyncio
async def test_inline_query_cached_fast_path_and_ssrf_and_uncached_placeholder() -> None:
    redis = _MemRedis()
    cache = TwoTierMediaCache(redis_client=redis, repo=None)  # type: ignore[arg-type]
    user_repo = MagicMock()
    user_repo.get_user = AsyncMock(
        return_value=SimpleNamespace(telegram_user_id=2001, is_banned=False)
    )

    for url, sig, mtype, fid in [
        ("https://example.com/v1", "auto_720p_50mb", OutputKind.VIDEO_MP4.value, "fid_v1"),
        ("https://example.com/p1", "image_best", OutputKind.IMAGE.value, "fid_p1"),
        ("https://example.com/a1", "mp3_audio", OutputKind.AUDIO_MP3.value, "fid_a1"),
        ("https://example.com/d1", "document", OutputKind.DOCUMENT.value, "fid_d1"),
    ]:
        norm = normalize_url(url)
        await cache.put(
            url_hash=norm.url_hash,
            format_signature=sig,
            entry=CachedMediaEntry(
                telegram_file_id=fid,
                telegram_file_unique_id=f"u_{fid}",
                media_type=mtype,
                file_size_bytes=1234,
                duration_seconds=10,
            ),
        )

    for url, expected_cls in [
        ("https://example.com/v1", InlineQueryResultCachedVideo),
        ("https://example.com/p1", InlineQueryResultCachedPhoto),
        ("https://example.com/a1", InlineQueryResultCachedAudio),
        ("https://example.com/d1", InlineQueryResultCachedDocument),
    ]:
        iq = MagicMock(spec=InlineQuery)
        iq.from_user = SimpleNamespace(id=2001)
        iq.query = url
        iq.answer = AsyncMock()
        await handle_inline_query(
            iq,
            media_cache=cache,
            user_repo=user_repo,
            bot_username="MediaSaveoBot",
        )
        res = iq.answer.call_args.kwargs["results"]
        assert isinstance(res[0], expected_cls)

    # SSRF internal IP is blocked safely
    iq_ssrf = MagicMock(spec=InlineQuery)
    iq_ssrf.from_user = SimpleNamespace(id=2001)
    iq_ssrf.query = "http://127.0.0.1/secret.mp4"
    iq_ssrf.answer = AsyncMock()
    await handle_inline_query(
        iq_ssrf,
        media_cache=cache,
        user_repo=user_repo,
        bot_username="MediaSaveoBot",
    )
    ssrf_res = iq_ssrf.answer.call_args.kwargs["results"][0]
    assert isinstance(ssrf_res, InlineQueryResultArticle)
    assert ssrf_res.id == "inline_invalid"

    # Uncached valid URL returns Download Media article with placeholder + keyboard
    iq_new = MagicMock(spec=InlineQuery)
    iq_new.from_user = SimpleNamespace(id=2001)
    iq_new.query = "https://example.com/fresh-video"
    iq_new.answer = AsyncMock()
    await handle_inline_query(
        iq_new,
        media_cache=cache,
        user_repo=user_repo,
        redis_client=redis,  # type: ignore[arg-type]
        bot_username="MediaSaveoBot",
    )
    article = iq_new.answer.call_args.kwargs["results"][0]
    assert isinstance(article, InlineQueryResultArticle)
    assert "Download Media" in article.title
    assert "Please wait" in article.input_message_content.message_text  # type: ignore[union-attr]
    assert article.reply_markup is not None


@pytest.mark.asyncio
async def test_chosen_inline_result_enqueues_with_dump_chat_or_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("bot.services.orchestrator.validate_url", AsyncMock(return_value=None))
    redis = _MemRedis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    user_repo = MagicMock()
    user_repo.get_user = AsyncMock(
        return_value=SimpleNamespace(telegram_user_id=3001, is_banned=False)
    )
    user_repo.upsert_user = AsyncMock()
    job_repo = MagicMock()
    orchestrator = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue,
        registry=MagicMock(),
    )

    bot = MagicMock()
    bot.edit_message_text = AsyncMock()

    # 1. Without INLINE_DUMP_CHAT_ID -> deep-link fallback button "Open in @MediaSaveoBot"
    chosen_no_dump = MagicMock(spec=ChosenInlineResult)
    chosen_no_dump.from_user = SimpleNamespace(id=3001)
    chosen_no_dump.result_id = "r1"
    chosen_no_dump.inline_message_id = "inl_msg_1"
    chosen_no_dump.query = "https://example.com/vid"
    chosen_no_dump.bot = bot

    await handle_chosen_inline_result(
        chosen_no_dump,
        job_service=orchestrator,
        user_repo=user_repo,
        settings=Settings(bot_token="123456:ABCDEF", inline_dump_chat_id=None),  # type: ignore[arg-type]
        bot_username="MediaSaveoBot",
    )
    bot.edit_message_text.assert_awaited_once()
    fb_markup = bot.edit_message_text.call_args.kwargs["reply_markup"]
    assert fb_markup.inline_keyboard[0][0].text == "Open in @MediaSaveoBot"
    assert fb_markup.inline_keyboard[0][0].url == "https://t.me/MediaSaveoBot?start=inline"

    # 2. With INLINE_DUMP_CHAT_ID -> enqueues ProcessingTask with inline_message_id + dump_chat_id
    chosen_ok = MagicMock(spec=ChosenInlineResult)
    chosen_ok.from_user = SimpleNamespace(id=3001)
    chosen_ok.result_id = "r2"
    chosen_ok.inline_message_id = "inl_msg_2"
    chosen_ok.query = "https://example.com/vid2"
    chosen_ok.bot = bot

    await handle_chosen_inline_result(
        chosen_ok,
        job_service=orchestrator,
        user_repo=user_repo,
        settings=Settings(bot_token="123456:ABCDEF", inline_dump_chat_id=-100555666),  # type: ignore[arg-type]
        bot_username="MediaSaveoBot",
    )
    assert len(redis.lists[PROCESSING_QUEUE_KEY]) == 1
    queued = ProcessingTask.model_validate_json(redis.lists[PROCESSING_QUEUE_KEY][0])
    assert queued.inline_message_id == "inl_msg_2"
    assert queued.inline_dump_chat_id == -100555666
    assert queued.chat_id == -100555666


@pytest.mark.asyncio
async def test_inline_worker_dump_upload_size_limit_and_edit_message_media(
    tmp_path: Path,
) -> None:
    redis = _MemRedis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    cache = TwoTierMediaCache(redis_client=redis, repo=None)  # type: ignore[arg-type]

    media_file = tmp_path / "video.mp4"
    media_file.write_bytes(b"mp4bytes")

    fmt = MediaFormat(
        format_id="22",
        format_signature="auto_720p_50mb",
        label="720p",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    adapter = MagicMock()
    adapter.provider_id = "direct_media"
    adapter.discover = AsyncMock(
        return_value=DiscoveryResult(
            provider_id="direct_media",
            normalized_url="https://example.com/inline.mp4",
            url_hash=normalize_url("https://example.com/inline.mp4").url_hash,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[
                MediaItem(
                    item_index=0,
                    title="Inline Clip",
                    source_url="https://example.com/inline.mp4",
                    formats=[fmt],
                )
            ],
            total_available_count=1,
        )
    )
    adapter.download = AsyncMock(return_value=media_file)
    registry = MagicMock()
    registry.resolve.return_value = adapter
    registry.get_by_id.return_value = adapter

    processor = MagicMock()
    processor.process = AsyncMock(
        return_value=ProcessedOutput(
            file_path=media_file,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=1_000_000,
            duration_seconds=5,
        )
    )

    delivery_router = MagicMock()
    delivery_router._cache = cache
    delivery_router._bot_api_max_bytes = 51_380_224
    delivery_router.deliver_file = AsyncMock(
        return_value=SimpleNamespace(
            via="bot_api",
            telegram_file_id="dump_fid_123",
            telegram_file_unique_id="dump_uniq_123",
            delivered_message_ids=(501,),
        )
    )

    group_repo = MagicMock()
    group_repo.record_group_download = AsyncMock()

    task = ProcessingTask(
        job_id=str(uuid4()),
        user_id=4001,
        chat_id=-100555666,
        status_message_id=0,
        item_index=0,
        format_signature="auto_720p_50mb",
        direct_mode=True,
        source_url="https://example.com/inline.mp4",
        url_hash=normalize_url("https://example.com/inline.mp4").url_hash,
        inline_message_id="inl_msg_99",
        inline_dump_chat_id=-100555666,
    )
    await process_media_task(
        task,
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=2_000_000_000,
        group_repo=group_repo,
    )
    delivery_router.deliver_file.assert_awaited_once()
    assert delivery_router.deliver_file.call_args.kwargs["chat_id"] == -100555666
    group_repo.record_group_download.assert_not_awaited()

    completed_events = [
        ev for _, raw in redis.published if (ev := ProgressEvent.model_validate_json(raw)).completed
    ]
    assert len(completed_events) == 1
    completed_ev = completed_events[0]
    assert completed_ev.completed is True
    assert completed_ev.inline_message_id == "inl_msg_99"
    assert completed_ev.telegram_file_id == "dump_fid_123"

    # Over 50 MB skips upload and emits InlineTooLarge
    redis.published.clear()
    delivery_router.deliver_file.reset_mock()
    processor.process = AsyncMock(
        return_value=ProcessedOutput(
            file_path=media_file,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=60_000_000,
            duration_seconds=5,
        )
    )
    await process_media_task(
        task,
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=2_000_000_000,
    )
    delivery_router.deliver_file.assert_not_awaited()
    too_large_events = [
        ev for _, raw in redis.published if (ev := ProgressEvent.model_validate_json(raw)).completed
    ]
    assert len(too_large_events) == 1
    too_large_ev = too_large_events[0]
    assert too_large_ev.bot_api_too_large is True
    assert too_large_ev.stage == "InlineTooLarge"

    # Verify _progress_listener calls edit_message_media on Completed and edit_message_text fallback
    events = [
        {"type": "message", "data": completed_ev.model_dump_json()},
        {"type": "message", "data": too_large_ev.model_dump_json()},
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
    fake_redis.pubsub.return_value = _FakePubSub()
    bot = MagicMock()
    bot.edit_message_media = AsyncMock()
    bot.edit_message_text = AsyncMock()

    with pytest.raises(asyncio.CancelledError):
        await _progress_listener(
            bot=bot,
            redis_client=fake_redis,
            bot_username="MediaSaveoBot",
        )

    bot.edit_message_media.assert_awaited_once()
    media_arg = bot.edit_message_media.call_args.kwargs["media"]
    assert isinstance(media_arg, InputMediaVideo)
    assert media_arg.media == "dump_fid_123"
    assert bot.edit_message_media.call_args.kwargs["reply_markup"] is None

    bot.edit_message_text.assert_awaited_once()
    fb_kb = bot.edit_message_text.call_args.kwargs["reply_markup"]
    assert fb_kb.inline_keyboard[0][0].text == "Open in @MediaSaveoBot"
    assert fb_kb.inline_keyboard[0][0].url == "https://t.me/MediaSaveoBot?start=inline"

    # If edit_message_media raises TelegramBadRequest, it falls back cleanly to edit_message_text
    bot2 = MagicMock()
    bot2.edit_message_media = AsyncMock(
        side_effect=TelegramBadRequest(method=MagicMock(), message="Bad Request: invalid media")
    )
    bot2.edit_message_text = AsyncMock()
    events_err = [{"type": "message", "data": completed_ev.model_dump_json()}]

    class _FakePubSubErr(_FakePubSub):
        async def listen(self) -> AsyncIterator[dict[str, object]]:
            for item in events_err:
                yield item
            raise asyncio.CancelledError

    fake_redis2 = MagicMock()
    fake_redis2.pubsub.return_value = _FakePubSubErr()
    with pytest.raises(asyncio.CancelledError):
        await _progress_listener(bot=bot2, redis_client=fake_redis2, bot_username="MediaSaveoBot")
    bot2.edit_message_text.assert_awaited_once()
