"""/start, /help, menu navigation, and Force-Join verification handlers."""

import contextlib
from datetime import UTC, datetime
from html import escape

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.types import CallbackQuery, Message

from bot.keyboards.common import (
    build_help_keyboard,
    build_limits_keyboard,
    build_start_keyboard,
)
from bot.services.force_join import ForceJoinService
from bot.services.telegram_retry import send_with_flood_guard
from bot.ui.messages import build_help_message, build_start_message
from bot.ui.stickers import send_optional_sticker
from core.config import Settings
from database.repositories.user_repo import UserRepository

router = Router(name="start_help")

_LIMITS_MESSAGE = (
    "⚙️ <b>Service Limits &amp; Delivery</b>\n\n"
    "<blockquote>"
    "• <b>Bot API Fast Path:</b> up to <code>50 MB</code>\n"
    "• <b>MTProto Direct Upload:</b> <code>50 MB - 2 GB</code>\n"
    "• <b>Formats:</b> MP4, MP3, M4A, Voice (Opus), Photos &amp; Albums"
    "</blockquote>"
)


def _resolve_admin_alert_target(settings: Settings | None) -> int | None:
    if settings is None:
        return None
    if settings.admin_alert_chat_id is not None:
        return settings.admin_alert_chat_id
    if settings.admin_user_ids:
        return settings.admin_user_ids[0]
    return None


@router.message(CommandStart())
async def handle_start(
    message: Message,
    settings: Settings | None = None,
    user_repo: UserRepository | None = None,
) -> None:
    """Handle /start command, register user, and send non-sensitive admin start alert."""
    user = message.from_user
    first_name = user.first_name if user else None
    username = user.username if user else None

    if user is not None and user_repo is not None:
        with contextlib.suppress(Exception):
            await user_repo.upsert_user(user.id, username=username)

    alert_chat_id = _resolve_admin_alert_target(settings)
    if user is not None and alert_chat_id is not None and message.bot is not None:
        bot_ref = message.bot
        # Never expose tokens or secrets; only public user summary + UTC timestamp.
        handle_str = f" (@{escape(username)})" if username else ""
        display_name = escape(first_name or "User")
        ts = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
        alert_text = (
            f"👋 <b>User Started Bot:</b> {display_name}{handle_str}\n"
            f"🆔 User ID: <code>{user.id}</code>\n"
            f"🕒 Time: <code>{ts}</code>"
        )
        await send_with_flood_guard(
            lambda: bot_ref.send_message(chat_id=alert_chat_id, text=alert_text),
            scope="admin_alert",
            chat_id=alert_chat_id,
            max_wait_seconds=3.0,
            retry_once=False,
        )

    welcome_sticker = settings.sticker_welcome_id if settings else None
    await send_optional_sticker(message.bot, chat_id=message.chat.id, sticker_id=welcome_sticker)
    await send_with_flood_guard(
        lambda: message.answer(
            text=build_start_message(first_name),
            reply_markup=build_start_keyboard(),
        ),
        scope="start_welcome",
        chat_id=message.chat.id,
        max_wait_seconds=5.0,
        retry_once=True,
    )


@router.message(Command("help"))
async def handle_help(message: Message) -> None:
    """Handle /help command with usage instructions."""
    await message.answer(
        text=build_help_message(),
        reply_markup=build_help_keyboard(),
    )


@router.callback_query(F.data == "fj:verify")
async def handle_force_join_verify(
    callback: CallbackQuery,
    force_join_service: ForceJoinService | None = None,
) -> None:
    """Clear membership cache and immediately re-check Force-Join status."""
    if force_join_service is None or not force_join_service.is_enabled:
        await callback.answer("Verified!")
        return

    bot = callback.bot
    if bot is None:
        await callback.answer("Unable to verify right now.", show_alert=True)
        return

    user_id = callback.from_user.id
    await force_join_service.invalidate(user_id)
    is_member = await force_join_service.check_membership(bot, user_id, bypass_cache=True)

    if not is_member:
        await callback.answer(
            "You haven't joined the channel yet. Please join first.",
            show_alert=True,
        )
        return

    if isinstance(callback.message, Message):
        first_name = callback.from_user.first_name
        with contextlib.suppress(TelegramBadRequest, TelegramRetryAfter):
            await callback.message.edit_text(
                text=build_start_message(first_name),
                reply_markup=build_start_keyboard(),
            )
    with contextlib.suppress(TelegramBadRequest, TelegramRetryAfter):
        await callback.answer("Verified! Welcome.")


@router.callback_query(F.data.in_({"menu:start", "menu:help", "menu:limits"}))
async def handle_menu_callback(callback: CallbackQuery) -> None:
    """Handle symmetrical navigation callbacks between start, help, and limits."""
    if not isinstance(callback.message, Message):
        await callback.answer("Menu is no longer available.", show_alert=False)
        return

    action = callback.data
    if action == "menu:help":
        text = build_help_message()
        markup = build_help_keyboard()
    elif action == "menu:limits":
        text = _LIMITS_MESSAGE
        markup = build_limits_keyboard()
    else:
        first_name = callback.from_user.first_name if callback.from_user else None
        text = build_start_message(first_name)
        markup = build_start_keyboard()

    with contextlib.suppress(TelegramBadRequest):
        await callback.message.edit_text(text=text, reply_markup=markup)
    await callback.answer()
