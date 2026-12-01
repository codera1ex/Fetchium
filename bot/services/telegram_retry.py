"""Shared flood-wait (`TelegramRetryAfter`) guard with bounded retry and cooldowns."""

import asyncio
import time
from collections.abc import Awaitable, Callable

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter

from core.logging import get_logger

logger = get_logger("bot.services.telegram_retry")

DEFAULT_MAX_RETRY_WAIT_SECONDS = 5.0
_COOLDOWN_UNTIL: dict[tuple[str, int | str], float] = {}


def clear_flood_cooldowns() -> None:
    """Reset in-memory flood cooldown state (primarily for isolated tests)."""
    _COOLDOWN_UNTIL.clear()


def is_in_flood_cooldown(scope: str, chat_id: int | str, *, now: float | None = None) -> bool:
    """Return True when (scope, chat_id) is currently inside a RetryAfter cooldown window."""
    current = now if now is not None else time.monotonic()
    return current < _COOLDOWN_UNTIL.get((scope, chat_id), 0.0)


async def send_with_flood_guard[T](
    action: Callable[[], Awaitable[T]],
    *,
    scope: str,
    chat_id: int | str,
    max_wait_seconds: float = DEFAULT_MAX_RETRY_WAIT_SECONDS,
    retry_once: bool = True,
    suppress_errors: tuple[type[Exception], ...] = (
        TelegramBadRequest,
        TelegramForbiddenError,
    ),
) -> T | None:
    """Execute a Telegram API call safely, honoring TelegramRetryAfter without crashing.

    - Skips immediately if `(scope, chat_id)` is already in an active flood cooldown.
    - When `TelegramRetryAfter` occurs:
      - Records a cooldown window matching `retry_after`.
      - If `retry_once` is True and `retry_after <= max_wait_seconds`, sleeps for the
        requested interval and retries once cleanly.
      - Otherwise returns `None` immediately so update handling stays responsive.
    """
    key = (scope, chat_id)
    now = time.monotonic()
    if now < _COOLDOWN_UNTIL.get(key, 0.0):
        logger.warning("telegram_flood_cooldown_skip", scope=scope, chat_id=str(chat_id))
        return None

    try:
        return await action()
    except TelegramRetryAfter as exc:
        wait_seconds = max(0.0, float(exc.retry_after))
        _COOLDOWN_UNTIL[key] = time.monotonic() + wait_seconds + 0.5
        logger.warning(
            "telegram_retry_after",
            scope=scope,
            chat_id=str(chat_id),
            retry_after=wait_seconds,
        )
        if retry_once and wait_seconds <= max_wait_seconds:
            await asyncio.sleep(wait_seconds + 0.25)
            try:
                result = await action()
                _COOLDOWN_UNTIL.pop(key, None)
                return result
            except TelegramRetryAfter as retry_exc:
                _COOLDOWN_UNTIL[key] = (
                    time.monotonic() + max(0.0, float(retry_exc.retry_after)) + 0.5
                )
                return None
            except suppress_errors:
                return None
        return None
    except suppress_errors:
        return None
