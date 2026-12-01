"""Unit tests for Phase 3 Telegram UI, pagination, callbacks, progress, and /status+/cancel."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.types import Message

from bot.handlers.callbacks import (
    _safe_answer_callback,
    _safe_edit_callback_message,
    handle_media_callback,
)
from bot.handlers.status import handle_cancel, handle_status
from bot.handlers.urls import extract_http_url, handle_url_message
from bot.keyboards.media import build_format_keyboard, build_multi_item_keyboard
from bot.services.callback_store import CallbackPayload, InMemoryCallbackStore, make_callback_data
from bot.services.job_facade import JobStatusSnapshot
from bot.ui.messages import (
    build_error_card,
    build_multi_item_page_card,
    build_single_item_card,
)
from bot.ui.progress import ProgressStage, ThrottledProgressUpdater
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError


class _FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        return self.now


class _FakeJobService:
    def __init__(self, discovery: DiscoveryResult | None = None) -> None:
        self.discovery = discovery
        self.enqueued: list[tuple[str, int, str]] = []
        self.cancelled_jobs: list[str] = []
        self.active_jobs: list[JobStatusSnapshot] = []
        self.error_to_raise: Exception | None = None

    async def start_discovery(
        self,
        *,
        user_id: int,
        chat_id: int,
        url: str,
        prefer_audio: bool = False,
    ) -> tuple[str, DiscoveryResult]:
        _ = (user_id, chat_id, url, prefer_audio)
        if self.error_to_raise is not None:
            raise self.error_to_raise
        assert self.discovery is not None
        return "job-123", self.discovery

    async def get_discovery(self, job_id: str) -> DiscoveryResult | None:
        _ = job_id
        return self.discovery

    async def enqueue_processing(
        self,
        *,
        user_id: int,
        chat_id: int,
        status_message_id: int,
        job_id: str,
        item_index: int,
        format_signature: str,
    ) -> None:
        _ = (user_id, chat_id, status_message_id)
        self.enqueued.append((job_id, item_index, format_signature))

    async def cancel_job(self, *, user_id: int, job_id: str) -> bool:
        _ = user_id
        self.cancelled_jobs.append(job_id)
        return True

    async def cancel_all_user_jobs(self, *, user_id: int) -> int:
        _ = user_id
        return len(self.active_jobs)

    async def list_user_jobs(self, *, user_id: int) -> list[JobStatusSnapshot]:
        _ = user_id
        return self.active_jobs


def _sample_items(count: int) -> list[MediaItem]:
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p MP4 (~12 MB)",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    return [
        MediaItem(
            item_index=i,
            title=f"Video <{i + 1}>",
            source_url=f"https://example.com/v/{i}",
            duration_seconds=65,
            formats=[fmt],
        )
        for i in range(count)
    ]


@pytest.mark.asyncio
async def test_keyboards_enforce_64_byte_callback_limit_and_pagination() -> None:
    store = InMemoryCallbackStore()
    items = _sample_items(12)

    multi_kb = await build_multi_item_keyboard(
        store=store,
        user_id=101,
        job_id="job-1",
        items=items,
        page=1,
        page_size=5,
    )
    texts = [btn.text for row in multi_kb.inline_keyboard for btn in row]
    assert "<< Prev" in texts
    assert "Page 2/3" in texts
    assert "Next >>" in texts
    assert "Cancel" in texts

    for row in multi_kb.inline_keyboard:
        assert len(row) <= 3
        for btn in row:
            assert btn.callback_data is not None
            assert len(btn.callback_data.encode("utf-8")) < 64

    fmt_kb = await build_format_keyboard(
        store=store,
        user_id=101,
        job_id="job-1",
        item=items[0],
        show_back=True,
    )
    fmt_texts = [btn.text for row in fmt_kb.inline_keyboard for btn in row]
    assert "<< Back" in fmt_texts
    assert "Cancel" in fmt_texts


def test_html_escaping_in_ui_cards() -> None:
    item = _sample_items(1)[0]
    card = build_single_item_card(item, "yt<dlp>")
    assert "Video &lt;1&gt;" in card
    assert "yt&lt;dlp&gt;" in card

    err = build_error_card("Bad <input> & error")
    assert "&lt;input&gt; &amp; error" in err

    discovery = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://example.com/list",
        url_hash="a" * 64,
        count_kind=DiscoveryCountKind.MULTIPLE,
        items=_sample_items(7),
        total_available_count=7,
    )
    page_card = build_multi_item_page_card(discovery, page=0, page_size=5)
    assert "Page <code>1/2</code>" in page_card
    assert "Video &lt;1&gt;" in page_card


@pytest.mark.asyncio
async def test_callback_rejects_stale_wrong_user_and_duplicate_taps() -> None:
    store = InMemoryCallbackStore()
    svc = _FakeJobService()
    token = await store.create_token(CallbackPayload(user_id=100, job_id="job-1", action="cancel"))

    # 1. Stale/unknown token
    stale_cb = MagicMock()
    stale_cb.message = MagicMock(spec=Message)
    stale_cb.data = "cb:nonexistent"
    stale_cb.from_user = MagicMock(id=100)
    stale_cb.answer = AsyncMock()
    await handle_media_callback(stale_cb, callback_store=store, job_service=svc)
    assert "expired" in stale_cb.answer.call_args.args[0].lower()

    # 2. Wrong user
    wrong_user_cb = MagicMock()
    wrong_user_cb.message = MagicMock(spec=Message)
    wrong_user_cb.data = make_callback_data(token)
    wrong_user_cb.from_user = MagicMock(id=999)
    wrong_user_cb.answer = AsyncMock()
    await handle_media_callback(wrong_user_cb, callback_store=store, job_service=svc)
    assert wrong_user_cb.answer.call_args.kwargs["show_alert"] is True
    assert svc.cancelled_jobs == []

    # 3. Valid user first tap succeeds; second immediate tap is deduplicated
    ok_cb = MagicMock()
    ok_cb.message = MagicMock(spec=Message)
    ok_cb.message.edit_text = AsyncMock()
    ok_cb.data = make_callback_data(token)
    ok_cb.from_user = MagicMock(id=100)
    ok_cb.answer = AsyncMock()
    await handle_media_callback(ok_cb, callback_store=store, job_service=svc)
    assert svc.cancelled_jobs == ["job-1"]

    await handle_media_callback(ok_cb, callback_store=store, job_service=svc)
    assert svc.cancelled_jobs == ["job-1"]  # Not called a second time


@pytest.mark.asyncio
async def test_throttled_progress_updater_throttles_and_handles_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _FakeClock()
    bot = MagicMock()
    bot.edit_message_text = AsyncMock()
    updater = ThrottledProgressUpdater(
        bot,
        chat_id=1,
        message_id=2,
        min_interval_seconds=3.0,
        clock=clock.monotonic,
    )

    # First edit runs
    assert await updater.update(stage=ProgressStage.DOWNLOADING, percent=10.0) is True
    # Within 3s on same stage -> throttled
    clock.now = 101.0
    assert await updater.update(stage=ProgressStage.DOWNLOADING, percent=25.0) is False
    # Stage change bypasses throttle
    assert await updater.update(stage=ProgressStage.REMUXING) is True
    # After 3s -> allowed
    clock.now = 105.0
    assert await updater.update(stage=ProgressStage.REMUXING, detail="Fast copy") is True

    # "message is not modified" does not crash
    bot.edit_message_text.side_effect = TelegramBadRequest(
        method=MagicMock(),
        message="Bad Request: message is not modified",
    )
    clock.now = 110.0
    assert await updater.update(stage=ProgressStage.UPLOADING, percent=50.0) is False

    # RetryAfter sleeps and does not crash
    slept: list[float] = []

    async def fake_sleep(delay: float) -> None:
        slept.append(delay)

    monkeypatch.setattr("bot.ui.progress.asyncio.sleep", fake_sleep)
    bot.edit_message_text.side_effect = TelegramRetryAfter(
        method=MagicMock(),
        message="Flood control",
        retry_after=2,
    )
    clock.now = 120.0
    assert await updater.update(stage=ProgressStage.UPLOADING, percent=80.0) is False
    assert slept == [2.5]


@pytest.mark.asyncio
async def test_url_intake_multi_video_never_auto_picks_and_handles_errors() -> None:
    assert extract_http_url("Check https://example.com/v?a=1!") == "https://example.com/v?a=1!"
    assert extract_http_url("ftp://example.com/v.mp4") is None

    store = InMemoryCallbackStore()
    discovery = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://example.com/list",
        url_hash="a" * 64,
        count_kind=DiscoveryCountKind.MULTIPLE,
        items=_sample_items(6),
        total_available_count=6,
    )
    svc = _FakeJobService(discovery=discovery)

    status_msg = MagicMock()
    status_msg.message_id = 55
    status_msg.edit_text = AsyncMock()

    msg = MagicMock()
    msg.from_user = MagicMock(id=42)
    msg.chat = MagicMock(id=42)
    msg.text = "https://example.com/list"
    msg.caption = None
    msg.answer = AsyncMock(return_value=status_msg)

    await handle_url_message(msg, job_service=svc, callback_store=store)
    assert svc.enqueued == []  # Never auto-picked!
    edit_kwargs = status_msg.edit_text.call_args.kwargs
    assert "Found 6 media items" in status_msg.edit_text.call_args.args[0]
    assert edit_kwargs["reply_markup"] is not None

    # MediaSaveoError renders user-safe error card
    svc.error_to_raise = MediaSaveoError(ErrorCode.ACCESS_RESTRICTED, "raw internal traceback")
    await handle_url_message(msg, job_service=svc, callback_store=store)
    err_text = status_msg.edit_text.call_args.args[0]
    assert "DRM-protected" in err_text
    assert "raw internal traceback" not in err_text


@pytest.mark.asyncio
async def test_status_and_cancel_commands() -> None:
    svc = _FakeJobService()
    svc.active_jobs = [
        JobStatusSnapshot(job_id="j1", title="Clip", stage="Downloading", progress_pct=40)
    ]

    msg = MagicMock()
    msg.from_user = MagicMock(id=42)
    msg.answer = AsyncMock()

    await handle_status(msg, job_service=svc)
    assert "Downloading (40%)" in msg.answer.call_args.args[0]

    await handle_cancel(msg, job_service=svc)
    assert "Cancelled 1 active job(s)" in msg.answer.call_args.args[0]


@pytest.mark.asyncio
async def test_safe_callback_answer_and_edit_suppress_expired_query_and_network_errors() -> None:
    cb = MagicMock()
    cb.answer = AsyncMock(
        side_effect=TelegramBadRequest(
            method=MagicMock(),
            message="Bad Request: query is too old and response timeout expired",
        )
    )
    await _safe_answer_callback(cb, "Expired", show_alert=False)

    cb.answer.side_effect = TelegramNetworkError(method=MagicMock(), message="Connection reset")
    await _safe_answer_callback(cb)

    msg = MagicMock(spec=Message)
    msg.edit_text = AsyncMock(
        side_effect=TelegramBadRequest(
            method=MagicMock(),
            message="Bad Request: message is not modified",
        )
    )
    await _safe_edit_callback_message(msg, "Same text")

    msg.edit_text.side_effect = TelegramNetworkError(method=MagicMock(), message="Timeout")
    await _safe_edit_callback_message(msg, "Retry")

    # End-to-end handle_media_callback also does not crash when answer raises expired BadRequest
    expired_cb = MagicMock()
    expired_cb.message = msg
    expired_cb.data = "cb:nonexistent_token"
    expired_cb.answer = AsyncMock(
        side_effect=TelegramBadRequest(
            method=MagicMock(),
            message=(
                "Bad Request: query is too old and response timeout expired or query ID is invalid"
            ),
        )
    )
    await handle_media_callback(
        expired_cb,
        callback_store=InMemoryCallbackStore(),
        job_service=_FakeJobService(),
    )
