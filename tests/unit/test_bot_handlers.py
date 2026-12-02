"""Unit tests for /start, /help, group welcome banner, and keyboards."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram.exceptions import TelegramBadRequest
from aiogram.types import CallbackQuery, ChatMemberUpdated, FSInputFile, Message

from bot.dispatcher import create_dispatcher
from bot.handlers.start_help import (
    GroupBotMentionFilter,
    get_welcome_banner_path,
    handle_bot_added_to_group,
    handle_bot_removed_from_group,
    handle_group_mention,
    handle_help,
    handle_menu_callback,
    handle_start,
)
from bot.keyboards.common import build_help_keyboard, build_start_keyboard
from bot.ui.messages import build_help_message, build_start_message


def test_start_message_escapes_html_and_fits_telegram_caption() -> None:
    msg = build_start_message("<script>alert(1)</script>")
    assert "<script>" not in msg
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in msg
    assert "<b>Media Saveo Bot</b>" in msg
    assert "/dl" not in msg
    assert "/audio" not in msg
    assert "/status" not in msg
    assert "link" in msg.lower()
    assert len(msg) <= 1024
    assert get_welcome_banner_path().is_file()


def test_help_message_contains_boundaries() -> None:
    msg = build_help_message()
    assert "<blockquote>" in msg
    assert "<code>2 GB</code>" in msg
    assert len(msg) <= 1024


def test_keyboards_callback_data_under_64_bytes() -> None:
    for markup in (build_start_keyboard(), build_help_keyboard()):
        for row in markup.inline_keyboard:
            assert len(row) <= 3
            for btn in row:
                assert btn.callback_data is not None
                assert len(btn.callback_data.encode("utf-8")) < 64


@pytest.mark.asyncio
async def test_handle_start_sends_photo_banner_with_caption_and_keyboard() -> None:
    message = MagicMock(spec=Message)
    message.from_user = SimpleNamespace(id=101, first_name="Alice", username="alice")
    message.chat = SimpleNamespace(id=101, type="private", title=None)
    message.bot = None
    message.answer = AsyncMock()
    message.answer_photo = AsyncMock()

    await handle_start(message)

    message.answer_photo.assert_awaited_once()
    message.answer.assert_not_awaited()
    kwargs = message.answer_photo.call_args.kwargs
    assert isinstance(kwargs["photo"], FSInputFile)
    assert kwargs["photo"].path == get_welcome_banner_path()
    assert "Alice" in kwargs["caption"]
    assert "<b>Media Saveo Bot</b>" in kwargs["caption"]
    assert kwargs["reply_markup"] is not None


@pytest.mark.asyncio
async def test_handle_start_in_group_sends_banner_and_skips_sticker() -> None:
    bot = MagicMock()
    bot.send_sticker = AsyncMock()
    message = MagicMock(spec=Message)
    message.from_user = SimpleNamespace(id=202, first_name="Bob", username="bob")
    message.chat = SimpleNamespace(id=-100555, type="supergroup", title="Media Lounge")
    message.bot = bot
    message.answer = AsyncMock()
    message.answer_photo = AsyncMock()

    settings = SimpleNamespace(
        admin_alert_chat_id=None,
        admin_user_ids=[],
        sticker_welcome_id="CAAC_welcome",
    )
    await handle_start(message, settings=settings)

    bot.send_sticker.assert_not_awaited()
    message.answer_photo.assert_awaited_once()
    kwargs = message.answer_photo.call_args.kwargs
    assert "Bob" in kwargs["caption"]
    assert kwargs["reply_markup"] is not None


@pytest.mark.asyncio
async def test_handle_start_falls_back_to_text_when_group_blocks_photos() -> None:
    message = MagicMock(spec=Message)
    message.from_user = SimpleNamespace(id=303, first_name="Cara", username=None)
    message.chat = SimpleNamespace(id=-100777, type="group", title="Restricted Group")
    message.bot = None
    message.answer_photo = AsyncMock(
        side_effect=TelegramBadRequest(
            method=MagicMock(),
            message="Bad Request: not enough rights to send photos to the chat",
        )
    )
    message.answer = AsyncMock()

    await handle_start(message)

    message.answer_photo.assert_awaited_once()
    message.answer.assert_awaited_once()
    kwargs = message.answer.call_args.kwargs
    assert "Cara" in kwargs["text"]
    assert kwargs["reply_markup"] is not None


@pytest.mark.asyncio
async def test_handle_bot_added_to_group_sends_welcome_banner() -> None:
    bot = MagicMock()
    bot.send_photo = AsyncMock()
    bot.send_message = AsyncMock()

    event = MagicMock(spec=ChatMemberUpdated)
    event.chat = SimpleNamespace(id=-100999, type="supergroup", title="Creators Club")
    event.from_user = SimpleNamespace(id=404, first_name="Dan")
    event.bot = bot

    await handle_bot_added_to_group(event)

    bot.send_photo.assert_awaited_once()
    bot.send_message.assert_not_awaited()
    kwargs = bot.send_photo.call_args.kwargs
    assert kwargs["chat_id"] == -100999
    assert isinstance(kwargs["photo"], FSInputFile)
    assert "Creators Club" in kwargs["caption"]
    assert kwargs["reply_markup"] is not None

    # Channel additions should not post a group welcome banner
    bot.send_photo.reset_mock()
    channel_event = MagicMock(spec=ChatMemberUpdated)
    channel_event.chat = SimpleNamespace(id=-100888, type="channel", title="Updates")
    channel_event.from_user = SimpleNamespace(id=404, first_name="Dan")
    channel_event.bot = bot

    await handle_bot_added_to_group(channel_event)
    bot.send_photo.assert_not_awaited()


@pytest.mark.asyncio
async def test_handle_menu_callback_edits_caption_on_photo_message() -> None:
    msg = MagicMock(spec=Message)
    msg.photo = [SimpleNamespace(file_id="photo_123")]
    msg.edit_caption = AsyncMock()
    msg.edit_text = AsyncMock()

    cb = MagicMock(spec=CallbackQuery)
    cb.data = "menu:help"
    cb.from_user = SimpleNamespace(id=101, first_name="Alice")
    cb.message = msg
    cb.answer = AsyncMock()

    await handle_menu_callback(cb)

    msg.edit_caption.assert_awaited_once()
    msg.edit_text.assert_not_awaited()
    assert "Help &amp; Usage" in msg.edit_caption.call_args.kwargs["caption"]
    cb.answer.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_help_sends_help_message() -> None:
    message = MagicMock()
    message.answer = AsyncMock()

    await handle_help(message)

    message.answer.assert_awaited_once()
    kwargs = message.answer.call_args.kwargs
    assert "Help &amp; Usage" in kwargs["text"]
    assert kwargs["reply_markup"] is not None


def test_create_dispatcher_with_memory_storage() -> None:
    dp = create_dispatcher(redis_client=None)
    assert len(dp.sub_routers) == 6
    used_updates = dp.resolve_used_update_types()
    assert "my_chat_member" in used_updates


@pytest.mark.asyncio
async def test_start_custom_emoji_error_falls_back_cleanly_without_losing_photo() -> None:
    message = MagicMock(spec=Message)
    message.from_user = SimpleNamespace(id=555, first_name="Aria", username="aria")
    message.chat = SimpleNamespace(id=555, type="private", title=None, username=None)
    message.bot = None
    message.answer_photo = AsyncMock(
        side_effect=[
            TelegramBadRequest(
                method=MagicMock(),
                message="Bad Request: can't use custom emoji",
            ),
            None,
        ]
    )
    message.answer = AsyncMock()

    await handle_start(message)

    assert message.answer_photo.await_count == 2
    message.answer.assert_not_awaited()
    fallback_caption = message.answer_photo.call_args_list[1].kwargs["caption"]
    fallback_markup = message.answer_photo.call_args_list[1].kwargs["reply_markup"]
    assert "<tg-emoji" not in fallback_caption
    for row in fallback_markup.inline_keyboard:
        for btn in row:
            assert btn.icon_custom_emoji_id is None


@pytest.mark.asyncio
async def test_group_username_mention_filter_activation_and_group_lifecycle() -> None:
    bot = MagicMock()
    bot.id = 777001
    bot.get_me = AsyncMock(return_value=SimpleNamespace(username="MediaSaveoBot"))
    bot.send_photo = AsyncMock()

    flt = GroupBotMentionFilter()

    # Plain mention in group activates
    mention_msg = MagicMock(spec=Message)
    mention_msg.chat = SimpleNamespace(
        id=-100444, type="supergroup", title="DL Lounge", username=None
    )
    mention_msg.from_user = SimpleNamespace(id=81, first_name="Kiran", username="kiran")
    mention_msg.text = "Hey @mediasaveobot"
    mention_msg.caption = None
    mention_msg.entities = []
    mention_msg.caption_entities = []
    mention_msg.bot = bot
    mention_msg.answer_photo = AsyncMock()
    mention_msg.answer = AsyncMock()
    assert await flt(mention_msg) is True

    # URL message mentioning bot must fall through to URL intake instead of triggering /start
    url_msg = MagicMock(spec=Message)
    url_msg.chat = mention_msg.chat
    url_msg.text = "@MediaSaveoBot https://youtu.be/abc123"
    url_msg.caption = None
    url_msg.entities = []
    url_msg.bot = bot
    assert await flt(url_msg) is False

    # Unrelated group chatter or lookalike handle must NOT match
    other_msg = MagicMock(spec=Message)
    other_msg.chat = mention_msg.chat
    other_msg.text = "Hello @MediaSaveoBot2"
    other_msg.caption = None
    other_msg.entities = []
    other_msg.bot = bot
    assert await flt(other_msg) is False

    user_repo = MagicMock()
    user_repo.upsert_user = AsyncMock()
    group_repo = MagicMock()
    group_repo.upsert_group = AsyncMock()
    group_repo.mark_group_removed = AsyncMock()

    await handle_group_mention(mention_msg, user_repo=user_repo, group_repo=group_repo)
    mention_msg.answer_photo.assert_awaited_once()
    user_repo.upsert_user.assert_awaited_once_with(81, username="kiran")
    group_repo.upsert_group.assert_awaited_once_with(
        -100444,
        title="DL Lounge",
        chat_type="supergroup",
        username=None,
        is_active=True,
        increment_interaction=True,
    )

    # Removal event marks group inactive
    leave_event = MagicMock(spec=ChatMemberUpdated)
    leave_event.chat = mention_msg.chat
    await handle_bot_removed_from_group(leave_event, group_repo=group_repo)
    group_repo.mark_group_removed.assert_awaited_once_with(-100444)

    # Supported Sites menu callback works smoothly
    menu_msg = MagicMock(spec=Message)
    menu_msg.photo = None
    menu_msg.chat = SimpleNamespace(id=555, type="private")
    menu_msg.edit_text = AsyncMock()
    cb = MagicMock(spec=CallbackQuery)
    cb.data = "menu:platforms"
    cb.from_user = SimpleNamespace(id=81, first_name="Kiran")
    cb.message = menu_msg
    cb.bot = bot
    cb.answer = AsyncMock()
    await handle_menu_callback(cb)
    menu_msg.edit_text.assert_awaited_once()
    assert "Supported Sources" in menu_msg.edit_text.call_args.kwargs["text"]
