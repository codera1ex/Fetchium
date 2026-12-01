"""Force-Join channel membership verification service with short Redis TTL cache."""

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from redis.asyncio import Redis

_JOINED_STATUSES = frozenset({"creator", "administrator", "member"})


def _parse_chat_target(channel_id: str) -> int | str:
    cleaned = channel_id.strip()
    if cleaned.lstrip("-").isdigit():
        return int(cleaned)
    return cleaned


class ForceJoinService:
    """Checks channel membership via get_chat_member with a short Redis cache."""

    def __init__(
        self,
        *,
        channel_id: str | None,
        channel_url: str | None = None,
        redis_client: Redis | None = None,
        cache_ttl_seconds: int = 30,
    ) -> None:
        self._channel_id = channel_id.strip() if channel_id and channel_id.strip() else None
        self.channel_url = channel_url.strip() if channel_url and channel_url.strip() else None
        self._redis = redis_client
        self._cache_ttl = cache_ttl_seconds

    @property
    def is_enabled(self) -> bool:
        """Return True when Force-Join channel gate is configured."""
        return self._channel_id is not None

    def _cache_key(self, user_id: int) -> str:
        return f"fj:member:{self._channel_id}:{user_id}"

    async def invalidate(self, user_id: int) -> None:
        """Clear cached membership status for user_id so next check hits Telegram API."""
        if not self.is_enabled or self._redis is None:
            return
        await self._redis.delete(self._cache_key(user_id))

    async def check_membership(
        self,
        bot: Bot,
        user_id: int,
        *,
        bypass_cache: bool = False,
    ) -> bool:
        """Return True if Force-Join is disabled or user_id is currently a channel member."""
        if not self.is_enabled or self._channel_id is None:
            return True

        key = self._cache_key(user_id)
        if not bypass_cache and self._redis is not None:
            cached = await self._redis.get(key)
            if cached == "1":
                return True
            if cached == "0":
                return False

        is_member = False
        try:
            member = await bot.get_chat_member(
                chat_id=_parse_chat_target(self._channel_id),
                user_id=user_id,
            )
            status = str(getattr(member, "status", "")).lower()
            if status in _JOINED_STATUSES:
                is_member = True
            elif status == "restricted":
                is_member = bool(getattr(member, "is_member", False))
        except (TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter):
            is_member = False

        if self._redis is not None:
            await self._redis.set(key, "1" if is_member else "0", ex=self._cache_ttl)

        return is_member
