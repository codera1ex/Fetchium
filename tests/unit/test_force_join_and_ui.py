"""Unit tests for Force-Join channel gate, continuous re-lock, premium UI cards, and stickers."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.types import CallbackQuery, InlineQuery, Message

from bot.handlers.start_help import handle_force_join_verify, handle_start
from bot.handlers.urls import handle_url_message
from bot.keyboards.common import build_force_join_keyboard
from bot.middlewares.force_join import ForceJoinMiddleware
from bot.services.callback_store import InMemoryCallbackStore
from bot.services.force_join import ForceJoinService
from bot.services.telegram_retry import clear_flood_cooldowns, is_in_flood_cooldown
from bot.ui.messages import build_channel_locked_card, build_start_message
from bot.ui.stickers import send_optional_sticker
from core.contracts.media import DiscoveryCountKind, DiscoveryResult, MediaFormat, MediaItem


class _FakeRedisFJ:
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "is_member_flag", "expected"),
    [
        ("member", True, True),
        ("administrator", True, True),
        ("creator", True, True),
        ("restricted", True, True),
        ("restricted", False, False),
        ("left", False, False),
        ("kicked", False, False),
    ],
)
async def test_force_join_statuses_and_continuous_relock(
    status: str,
    is_member_flag: bool,
    expected: bool,
) -> None:
    redis = _FakeRedisFJ()
    svc = ForceJoinService(
        channel_id="-1001234567890",
        channel_url="https://t.me/mediasaveo_updates",
        redis_client=redis,  # type: ignore[arg-type]
    )
    bot = MagicMock()
    bot.get_chat_member = AsyncMock(
        return_value=SimpleNamespace(status=status, is_member=is_member_flag)
    )
    assert await svc.check_membership(bot, user_id=50) is expected


@pytest.mark.asyncio
async def test_force_join_middleware_blocks_message_callback_inline_and_relocks_on_leave() -> None:
    redis = _FakeRedisFJ()
    svc = ForceJoinService(
        channel_id="@mediasaveo_updates",
        channel_url="https://t.me/mediasaveo_updates",
        redis_client=redis,  # type: ignore[arg-type]
    )
    mw = ForceJoinMiddleware()
    handler = AsyncMock(return_value="handled")

    bot = MagicMock()
    # Initially user is a member
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="member"))

    msg = MagicMock(spec=Message)
    msg.from_user = SimpleNamespace(id=77, first_name="Bob")
    msg.chat = SimpleNamespace(id=77)
    msg.text = "https://example.com/video"
    msg.answer = AsyncMock()

    res1 = await mw(handler, msg, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
    assert res1 == "handled"
    handler.assert_awaited_once()

    # User later leaves the channel and cache expires/invalidates -> continuously re-locked!
    await svc.invalidate(77)
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="left"))
    handler.reset_mock()

    res2 = await mw(handler, msg, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
    assert res2 is None
    handler.assert_not_awaited()
    assert "Channel Membership Required" in msg.answer.call_args.args[0]

    # CallbackQuery blocked
    cb = MagicMock(spec=CallbackQuery)
    cb.from_user = SimpleNamespace(id=77)
    cb.data = "cb:tok123"
    cb.message = msg
    cb.answer = AsyncMock()
    res_cb = await mw(handler, cb, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
    assert res_cb is None
    cb.answer.assert_awaited_once()

    # InlineQuery blocked with Join button
    iq = MagicMock(spec=InlineQuery)
    iq.from_user = SimpleNamespace(id=77)
    iq.answer = AsyncMock()
    res_iq = await mw(handler, iq, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
    assert res_iq is None
    assert iq.answer.call_args.kwargs["button"].start_parameter == "join"


@pytest.mark.asyncio
async def test_force_join_verify_button_invalidates_cache_and_unlocks() -> None:
    redis = _FakeRedisFJ()
    # Pre-seed stale "0" cache
    redis.store["fj:member:-100999:88"] = "0"
    svc = ForceJoinService(
        channel_id="-100999",
        channel_url="https://t.me/updates",
        redis_client=redis,  # type: ignore[arg-type]
    )

    bot = MagicMock()
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="member"))

    msg = MagicMock(spec=Message)
    msg.edit_text = AsyncMock()
    cb = MagicMock(spec=CallbackQuery)
    cb.from_user = SimpleNamespace(id=88, first_name="Cara")
    cb.bot = bot
    cb.message = msg
    cb.answer = AsyncMock()

    await handle_force_join_verify(cb, force_join_service=svc)
    bot.get_chat_member.assert_awaited_once()
    assert "Media Saveo Bot" in msg.edit_text.call_args.kwargs["text"]
    assert "Verified" in cb.answer.call_args.args[0]


@pytest.mark.asyncio
async def test_force_join_disabled_when_not_configured() -> None:
    svc = ForceJoinService(channel_id=None)
    assert svc.is_enabled is False
    bot = MagicMock()
    assert await svc.check_membership(bot, user_id=1) is True


def test_premium_cards_and_force_join_keyboard() -> None:
    card = build_channel_locked_card("https://t.me/mediasaveo")
    assert "Channel Membership Required" in card
    assert "<blockquote>" in card

    welcome = build_start_message("A<B>")
    assert "A&lt;B&gt;" in welcome

    kb = build_force_join_keyboard("https://t.me/mediasaveo")
    assert kb.inline_keyboard[0][0].url == "https://t.me/mediasaveo"
    assert kb.inline_keyboard[1][0].callback_data == "fj:verify"


@pytest.mark.asyncio
async def test_send_optional_sticker_handles_none_and_bad_request() -> None:
    bot = MagicMock()
    bot.send_sticker = AsyncMock()

    assert await send_optional_sticker(bot, chat_id=1, sticker_id=None) is False
    bot.send_sticker.assert_not_awaited()

    assert await send_optional_sticker(bot, chat_id=1, sticker_id="CAACAgIAAxkBAA") is True
    bot.send_sticker.assert_awaited_once()

    bot.send_sticker.side_effect = TelegramBadRequest(
        method=MagicMock(),
        message="Bad Request: wrong file identifier",
    )
    assert await send_optional_sticker(bot, chat_id=1, sticker_id="invalid_id") is False


@pytest.mark.asyncio
async def test_force_join_prompts_handle_retry_after_bounded_and_cooldown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_flood_cooldowns()
    slept: list[float] = []

    async def fake_sleep(delay: float) -> None:
        slept.append(delay)

    monkeypatch.setattr("bot.services.telegram_retry.asyncio.sleep", fake_sleep)

    svc = ForceJoinService(
        channel_id="-100123",
        channel_url="https://t.me/mediasaveo",
        redis_client=None,
    )
    mw = ForceJoinMiddleware()
    handler = AsyncMock()
    bot = MagicMock()
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="left"))
    bot.send_sticker = AsyncMock(
        side_effect=TelegramRetryAfter(method=MagicMock(), message="Flood", retry_after=15)
    )
    settings = SimpleNamespace(sticker_locked_id="CAAC_locked")

    # 1. Short RetryAfter (1s) -> bounded sleep + single retry succeeds
    msg_short = MagicMock(spec=Message)
    msg_short.from_user = SimpleNamespace(id=401, first_name="Dan")
    msg_short.chat = SimpleNamespace(id=401)
    msg_short.text = "https://example.com/v"
    msg_short.answer = AsyncMock(
        side_effect=[
            TelegramRetryAfter(method=MagicMock(), message="Flood", retry_after=1),
            None,
        ]
    )
    res_short = await mw(
        handler,
        msg_short,
        {"force_join_service": svc, "bot": bot, "admin_user_ids": [], "settings": settings},
    )
    assert res_short is None
    assert slept == [1.25]
    assert msg_short.answer.await_count == 2
    handler.assert_not_awaited()

    # 2. Long RetryAfter (30s) -> skips wait immediately and enters cooldown for repeated prompts
    msg_long = MagicMock(spec=Message)
    msg_long.from_user = SimpleNamespace(id=402, first_name="Eve")
    msg_long.chat = SimpleNamespace(id=402)
    msg_long.text = "https://example.com/v2"
    msg_long.answer = AsyncMock(
        side_effect=TelegramRetryAfter(method=MagicMock(), message="Flood", retry_after=30)
    )
    await mw(handler, msg_long, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
    assert slept == [1.25]  # Did not sleep for 30s
    assert is_in_flood_cooldown("force_join_prompt", 402) is True

    # Repeated prompt during cooldown skips answer call completely
    await mw(handler, msg_long, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
    assert msg_long.answer.await_count == 1

    # 3. CallbackQuery + InlineQuery + get_chat_member flood waits never crash
    cb = MagicMock(spec=CallbackQuery)
    cb.from_user = SimpleNamespace(id=403)
    cb.data = "cb:123"
    cb.message = msg_long
    cb.answer = AsyncMock(
        side_effect=TelegramRetryAfter(method=MagicMock(), message="Flood", retry_after=10)
    )
    assert (
        await mw(handler, cb, {"force_join_service": svc, "bot": bot, "admin_user_ids": []}) is None
    )

    iq = MagicMock(spec=InlineQuery)
    iq.from_user = SimpleNamespace(id=404)
    iq.answer = AsyncMock(
        side_effect=TelegramRetryAfter(method=MagicMock(), message="Flood", retry_after=10)
    )
    assert (
        await mw(handler, iq, {"force_join_service": svc, "bot": bot, "admin_user_ids": []}) is None
    )

    bot.get_chat_member.side_effect = TelegramRetryAfter(
        method=MagicMock(),
        message="Flood",
        retry_after=5,
    )
    assert await svc.check_membership(bot, user_id=405) is False
    clear_flood_cooldowns()


@pytest.mark.asyncio
async def test_admin_start_alert_handles_retry_after_with_cooldown() -> None:
    clear_flood_cooldowns()
    bot = MagicMock()
    bot.send_message = AsyncMock(
        side_effect=TelegramRetryAfter(method=MagicMock(), message="Flood", retry_after=25)
    )
    settings = SimpleNamespace(
        admin_alert_chat_id=9001,
        admin_user_ids=[9001],
        sticker_welcome_id=None,
    )
    msg = MagicMock(spec=Message)
    msg.from_user = SimpleNamespace(id=501, first_name="Nia", username="nia_u")
    msg.chat = SimpleNamespace(id=501, type="private")
    msg.bot = bot
    msg.answer = AsyncMock()
    msg.answer_photo = AsyncMock()

    # First /start triggers RetryAfter on admin alert, still delivers welcome card immediately
    await handle_start(msg, settings=settings, user_repo=None)
    assert bot.send_message.await_count == 1
    assert msg.answer_photo.await_count == 1
    assert is_in_flood_cooldown("admin_alert", 9001) is True

    # Second /start skips admin alert during active cooldown, welcome card still sent
    await handle_start(msg, settings=settings, user_repo=None)
    assert bot.send_message.await_count == 1
    assert msg.answer_photo.await_count == 2
    clear_flood_cooldowns()


@pytest.mark.asyncio
async def test_group_bypasses_force_join_and_auto_targets_720p_without_quality_prompt() -> None:
    svc = ForceJoinService(
        channel_id="-100123",
        channel_url="https://t.me/mediasaveo",
        redis_client=None,
    )
    mw = ForceJoinMiddleware()
    bot = MagicMock()
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="left"))

    group_msg = MagicMock(spec=Message)
    group_msg.from_user = SimpleNamespace(id=701)
    group_msg.chat = SimpleNamespace(id=-100888, type="supergroup")
    group_msg.text = "https://youtube.com/watch?v=grp1"
    group_msg.caption = None
    group_msg.date = None
    status_msg = MagicMock(spec=Message)
    status_msg.message_id = 55
    status_msg.edit_text = AsyncMock()
    group_msg.answer = AsyncMock(return_value=status_msg)

    inner_handler = AsyncMock(return_value="ok")
    res = await mw(
        inner_handler,
        group_msg,
        {"force_join_service": svc, "bot": bot, "admin_user_ids": []},
    )
    assert res == "ok"
    bot.get_chat_member.assert_not_awaited()

    # Now verify URL intake in group targets 720p directly without quality menu
    discovery = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://youtube.com/watch?v=grp1",
        url_hash="g" * 64,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[
            MediaItem(
                item_index=0,
                title="Group Video",
                source_url="https://youtube.com/watch?v=grp1",
                formats=[
                    MediaFormat(
                        format_id="137+140",
                        format_signature="mp4_1080p",
                        label="1080p MP4",
                        ext="mp4",
                        height=1080,
                    ),
                    MediaFormat(
                        format_id="22",
                        format_signature="mp4_720p",
                        label="720p MP4",
                        ext="mp4",
                        height=720,
                    ),
                    MediaFormat(
                        format_id="18",
                        format_signature="mp4_360p",
                        label="360p MP4",
                        ext="mp4",
                        height=360,
                    ),
                ],
            )
        ],
        total_available_count=1,
    )
    job_service = MagicMock()
    job_service.start_discovery = AsyncMock(return_value=("job-grp-1", discovery))
    job_service.enqueue_processing = AsyncMock()

    await handle_url_message(
        group_msg,
        job_service=job_service,
        callback_store=InMemoryCallbackStore(),
    )
    job_service.enqueue_processing.assert_awaited_once()
    assert job_service.enqueue_processing.call_args.kwargs["format_signature"] == "mp4_720p"
    # Group auto-pick keeps static Please wait message without quality keyboard or edits
    assert "Please wait" in group_msg.answer.call_args.args[0]
    assert group_msg.answer.call_args.kwargs.get("reply_markup") is None
    status_msg.edit_text.assert_not_awaited()


@pytest.mark.asyncio
async def test_private_dm_strictly_enforces_force_join_and_shows_quality_prompt() -> None:
    svc = ForceJoinService(
        channel_id="-100123",
        channel_url="https://t.me/mediasaveo",
        redis_client=None,
    )
    mw = ForceJoinMiddleware()
    bot = MagicMock()
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="left"))

    dm_msg = MagicMock(spec=Message)
    dm_msg.from_user = SimpleNamespace(id=702, first_name="DMUser")
    dm_msg.chat = SimpleNamespace(id=702, type="private")
    dm_msg.text = "https://youtube.com/watch?v=dm1"
    dm_msg.caption = None
    dm_msg.date = None
    status_msg = MagicMock(spec=Message)
    status_msg.message_id = 66
    status_msg.edit_text = AsyncMock()
    dm_msg.answer = AsyncMock(return_value=status_msg)

    inner = AsyncMock()
    assert (
        await mw(inner, dm_msg, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
        is None
    )
    inner.assert_not_awaited()
    assert "Channel Membership Required" in dm_msg.answer.call_args.args[0]

    # Once user joins, DM renders interactive quality selection menu instead of auto-enqueueing
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="member"))
    await mw(inner, dm_msg, {"force_join_service": svc, "bot": bot, "admin_user_ids": []})
    inner.assert_awaited_once()

    discovery = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://youtube.com/watch?v=dm1",
        url_hash="d" * 64,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[
            MediaItem(
                item_index=0,
                title="DM Video",
                source_url="https://youtube.com/watch?v=dm1",
                formats=[
                    MediaFormat(
                        format_id="22",
                        format_signature="mp4_720p",
                        label="720p MP4",
                        ext="mp4",
                        height=720,
                    )
                ],
            )
        ],
        total_available_count=1,
    )
    job_service = MagicMock()
    job_service.start_discovery = AsyncMock(return_value=("job-dm-1", discovery))
    job_service.enqueue_processing = AsyncMock()

    await handle_url_message(
        dm_msg, job_service=job_service, callback_store=InMemoryCallbackStore()
    )
    job_service.enqueue_processing.assert_not_awaited()
    assert status_msg.edit_text.call_args.kwargs["reply_markup"] is not None
