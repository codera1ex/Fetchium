"""Shared helper for resolving and caching the Telegram bot's public @username."""

import contextlib
import inspect

from aiogram import Bot

_BOT_USERNAME_CACHE: dict[int, str] = {}


async def resolve_bot_username(bot: Bot | None) -> str | None:
    """Dynamically resolve the bot's @username via bot.get_me() with per-instance cache."""
    if bot is None:
        return None
    raw_id = getattr(bot, "id", None)
    bot_key = raw_id if isinstance(raw_id, int) else None
    if bot_key is not None and bot_key in _BOT_USERNAME_CACHE:
        return _BOT_USERNAME_CACHE[bot_key]

    get_me_fn = getattr(bot, "get_me", None)
    if not callable(get_me_fn):
        return None
    with contextlib.suppress(Exception):
        me_res = get_me_fn()
        me = await me_res if inspect.isawaitable(me_res) else me_res
        uname = getattr(me, "username", None)
        if isinstance(uname, str) and uname.strip():
            clean = uname.strip().lstrip("@")
            if bot_key is not None:
                _BOT_USERNAME_CACHE[bot_key] = clean
            return clean
    return None
