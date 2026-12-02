"""Force-Join channel membership verification service with short Redis TTL cache."""

import structlog
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from redis.asyncio import Redis

logger = structlog.get_logger(__name__)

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
        self._pending_refs: dict[int, int] = {}

    @property
    def is_enabled(self) -> bool:
        """Return True when Force-Join channel gate is configured."""
        return self._channel_id is not None

    def _cache_key(self, user_id: int) -> str:
        return f"fj:member:{self._channel_id}:{user_id}"

    def _pending_ref_key(self, user_id: int) -> str:
        return f"fj:pending_ref:{user_id}"

    async def store_pending_referrer(
        self,
        user_id: int,
        referrer_id: int,
        *,
        ttl_seconds: int = 86400,
    ) -> None:
        """Persist a referral inviter ID while a user is blocked by Force-Join."""
        if referrer_id <= 0 or referrer_id == user_id:
            return
        self._pending_refs[user_id] = referrer_id
        if self._redis is None:
            return
        try:
            await self._redis.setex(self._pending_ref_key(user_id), ttl_seconds, str(referrer_id))
        except Exception as exc:
            logger.warning("force_join_pending_ref_store_failed", user_id=user_id, error=str(exc))

    async def pop_pending_referrer(self, user_id: int) -> int | None:
        """Atomically retrieve and clear any stored pending referrer ID for user_id."""
        fallback = self._pending_refs.pop(user_id, None)
        if self._redis is None:
            return fallback
        key = self._pending_ref_key(user_id)
        try:
            if hasattr(self._redis, "getdel"):
                raw = await self._redis.getdel(key)
            else:
                raw = await self._redis.get(key)
                if raw is not None:
                    await self._redis.delete(key)
        except Exception as exc:
            logger.warning("force_join_pending_ref_pop_failed", user_id=user_id, error=str(exc))
            return fallback
        if raw is None:
            return fallback
        text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        try:
            parsed = int(text)
        except ValueError:
            return fallback
        return parsed if parsed > 0 and parsed != user_id else None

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
