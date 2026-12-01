"""Global maintenance pause state helper (ADM-03)."""

from redis.asyncio import Redis

PAUSED_KEY = "bot:paused"


async def is_bot_paused(redis_client: Redis | None) -> bool:
    """Return True if global maintenance pause is enabled."""
    if redis_client is None:
        return False
    return bool(await redis_client.get(PAUSED_KEY))


async def set_bot_paused(redis_client: Redis | None, paused: bool) -> None:
    """Toggle global maintenance pause flag in Redis."""
    if redis_client is None:
        return
    if paused:
        await redis_client.set(PAUSED_KEY, "1")
    else:
        await redis_client.delete(PAUSED_KEY)
