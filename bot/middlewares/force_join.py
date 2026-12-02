"""Force-Join channel gate middleware with continuous re-lock on leave."""

from collections.abc import Awaitable, Callable
from typing import Any

from aiogram import BaseMiddleware, Bot
from aiogram.types import (
    CallbackQuery,
    InlineQuery,
    InlineQueryResultsButton,
    Message,
    TelegramObject,
)

from bot.keyboards.common import build_force_join_keyboard
from bot.middlewares.auth_admin import is_admin_user
from bot.services.force_join import ForceJoinService
from bot.services.telegram_retry import send_with_flood_guard
from bot.ui.messages import build_channel_locked_card
from bot.ui.stickers import send_optional_sticker

_GROUP_CHAT_TYPES = frozenset({"group", "supergroup"})


def _get_event_chat_type(event: TelegramObject) -> str | None:
    if isinstance(event, Message):
        raw = getattr(event.chat, "type", None)
        return str(raw).lower() if isinstance(raw, str) else None
    if isinstance(event, CallbackQuery):
        if event.message is not None:
            raw = getattr(event.message.chat, "type", None)
            return str(raw).lower() if isinstance(raw, str) else None
        return None
    if isinstance(event, InlineQuery):
        raw = getattr(event, "chat_type", None)
        return str(raw).lower() if isinstance(raw, str) else None
    return None


class ForceJoinMiddleware(BaseMiddleware):
    """Outer middleware enforcing channel membership in DMs while bypassing groups."""

    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        force_join: ForceJoinService | None = data.get("force_join_service")
        if force_join is None or not force_join.is_enabled:
            return await handler(event, data)

        # Group/supergroup chats never enforce channel force-join.
        if _get_event_chat_type(event) in _GROUP_CHAT_TYPES:
            return await handler(event, data)

        from_user = getattr(event, "from_user", None)
        user_id: int | None = from_user.id if from_user is not None else None
        if user_id is None:
            return await handler(event, data)

        admin_ids: list[int] = data.get("admin_user_ids") or []
        if is_admin_user(user_id, admin_ids):
            return await handler(event, data)

        # Keep /help accessible and allow the "I Joined" verification callback through.
        if isinstance(event, Message):
            text = (event.text or "").strip().lower()
            if text.startswith("/help"):
                return await handler(event, data)
        elif isinstance(event, CallbackQuery) and event.data == "fj:verify":
            return await handler(event, data)

        bot: Bot | None = data.get("bot")
        if bot is None:
            return await handler(event, data)

        if await force_join.check_membership(bot, user_id):
            return await handler(event, data)

        # User is not a member (or left the channel): block and prompt to join.
        settings = data.get("settings")
        locked_sticker = getattr(settings, "sticker_locked_id", None) if settings else None
        locked_text = build_channel_locked_card(force_join.channel_url)
        locked_kb = build_force_join_keyboard(force_join.channel_url)

        if isinstance(event, Message):
            from database.repositories.referral_repo import parse_referral_referrer_id

            referrer_id = parse_referral_referrer_id(event.text or "")
            if referrer_id is not None and referrer_id != user_id:
                await force_join.store_pending_referrer(user_id, referrer_id)
            await send_optional_sticker(bot, chat_id=event.chat.id, sticker_id=locked_sticker)
            await send_with_flood_guard(
                lambda: event.answer(locked_text, reply_markup=locked_kb),
                scope="force_join_prompt",
                chat_id=event.chat.id,
                max_wait_seconds=5.0,
                retry_once=True,
            )
            return None

        if isinstance(event, CallbackQuery):
            await send_with_flood_guard(
                lambda: event.answer("Please join our channel to continue.", show_alert=True),
                scope="force_join_cb_ack",
                chat_id=user_id,
                retry_once=False,
            )
            if isinstance(event.message, Message):
                msg_target = event.message
                await send_with_flood_guard(
                    lambda: msg_target.answer(locked_text, reply_markup=locked_kb),
                    scope="force_join_prompt",
                    chat_id=msg_target.chat.id,
                    max_wait_seconds=5.0,
                    retry_once=True,
                )
            return None

        if isinstance(event, InlineQuery):
            await send_with_flood_guard(
                lambda: event.answer(
                    results=[],
                    cache_time=1,
                    is_personal=True,
                    button=InlineQueryResultsButton(
                        text="Join Channel to Use Bot",
                        start_parameter="join",
                    ),
                ),
                scope="force_join_inline",
                chat_id=user_id,
                retry_once=False,
            )
            return None

        return None
