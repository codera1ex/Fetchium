"""Early ingress access control middleware enforcing User.is_banned across updates."""

import contextlib
import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from aiogram import BaseMiddleware
from aiogram.types import CallbackQuery, InlineQuery, Message, TelegramObject

from bot.middlewares.auth_admin import is_admin_user
from database.repositories.user_repo import is_repo_user_banned

BAN_CACHE_KEY_PREFIX = "ban:user:"
BAN_CACHE_TTL_SECONDS = 30
BANNED_USER_MESSAGE = "🚫 Your account has been restricted from using this bot."


async def check_user_banned(
    *,
    user_id: int,
    user_repo: Any | None = None,
    redis_client: Any | None = None,
    settings: Any | None = None,
    admin_user_ids: list[int] | set[int] | None = None,
) -> bool:
    """Return True if user_id is banned (with short Redis cache fallback to DB)."""
    resolved_admins = (
        admin_user_ids if admin_user_ids is not None else getattr(settings, "admin_user_ids", None)
    )
    if resolved_admins and is_admin_user(user_id, resolved_admins):
        return False

    cache_key = f"{BAN_CACHE_KEY_PREFIX}{user_id}"
    if redis_client is not None and callable(getattr(redis_client, "get", None)):
        with contextlib.suppress(Exception):
            raw = redis_client.get(cache_key)
            cached = await raw if inspect.isawaitable(raw) else raw
            if cached is not None:
                text = cached.decode("utf-8") if isinstance(cached, bytes) else str(cached)
                if text == "1":
                    return True
                if text == "0":
                    return False

    banned = False
    with contextlib.suppress(Exception):
        banned = await is_repo_user_banned(user_repo, user_id)

    if redis_client is not None and callable(getattr(redis_client, "setex", None)):
        with contextlib.suppress(Exception):
            set_res = redis_client.setex(
                cache_key,
                BAN_CACHE_TTL_SECONDS,
                "1" if banned else "0",
            )
            if inspect.isawaitable(set_res):
                await set_res

    return banned


class BanCheckMiddleware(BaseMiddleware):
    """Block banned users at ingress before Force-Join or command/URL handlers run."""

    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        from_user = getattr(event, "from_user", None)
        if from_user is None:
            return await handler(event, data)

        user_id = int(from_user.id)
        banned = await check_user_banned(
            user_id=user_id,
            user_repo=data.get("user_repo"),
            redis_client=data.get("redis_client"),
            settings=data.get("settings"),
            admin_user_ids=data.get("admin_user_ids"),
        )
        if not banned:
            return await handler(event, data)

        if isinstance(event, CallbackQuery):
            with contextlib.suppress(Exception):
                await event.answer(BANNED_USER_MESSAGE, show_alert=True)
            return None
        if isinstance(event, InlineQuery):
            with contextlib.suppress(Exception):
                await event.answer([], cache_time=5, is_personal=True)
            return None
        if isinstance(event, Message):
            chat_type = str(getattr(event.chat, "type", "")).lower()
            if chat_type == "private":
                with contextlib.suppress(Exception):
                    await event.answer(BANNED_USER_MESSAGE)
            return None
        return None
