"""Unit tests for /start and /help handlers and keyboards."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from bot.dispatcher import create_dispatcher
from bot.handlers.start_help import handle_help, handle_start
from bot.keyboards.common import build_help_keyboard, build_start_keyboard
from bot.ui.messages import build_help_message, build_start_message


def test_start_message_escapes_html() -> None:
    msg = build_start_message("<script>alert(1)</script>")
    assert "<script>" not in msg
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in msg
    assert "<b>Fetchium Media Bot</b>" in msg


def test_help_message_contains_boundaries() -> None:
    msg = build_help_message()
    assert "<blockquote>" in msg
    assert "<code>2 GB</code>" in msg


def test_keyboards_callback_data_under_64_bytes() -> None:
    for markup in (build_start_keyboard(), build_help_keyboard()):
        for row in markup.inline_keyboard:
            assert len(row) <= 3
            for btn in row:
                assert btn.callback_data is not None
                assert len(btn.callback_data.encode("utf-8")) < 64


@pytest.mark.asyncio
async def test_handle_start_sends_html_and_keyboard() -> None:
    message = MagicMock()
    message.from_user = MagicMock(first_name="Alice")
    message.answer = AsyncMock()

    await handle_start(message)

    message.answer.assert_awaited_once()
    kwargs = message.answer.call_args.kwargs
    assert "Alice" in kwargs["text"]
    assert kwargs["reply_markup"] is not None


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
