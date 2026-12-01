"""Safe optional Telegram sticker helper for welcome, locked, and success states."""

from aiogram import Bot

from bot.services.telegram_retry import send_with_flood_guard


async def send_optional_sticker(
    bot: Bot | None,
    *,
    chat_id: int,
    sticker_id: str | None,
) -> bool:
    """Send a Telegram sticker if configured, ignoring invalid/expired/flood states."""
    if bot is None or not sticker_id or not sticker_id.strip():
        return False

    send_fn = getattr(bot, "send_sticker", None)
    if send_fn is None:
        return False

    cleaned = sticker_id.strip()

    async def _send() -> bool:
        await send_fn(chat_id=chat_id, sticker=cleaned)
        return True

    result = await send_with_flood_guard(
        _send,
        scope="sticker",
        chat_id=chat_id,
        retry_once=False,
    )
    return bool(result)
