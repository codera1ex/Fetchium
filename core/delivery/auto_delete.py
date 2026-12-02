"""Durable Redis ZSET scheduler for 1-minute safety auto-delete messages."""

import time
from collections.abc import Awaitable
from typing import cast

from pydantic import BaseModel
from redis.asyncio import Redis

AUTODELETE_ZSET_KEY = "autodelete:messages"


class AutoDeleteEntry(BaseModel):
    """Scheduled Telegram message deletion record."""

    chat_id: int
    message_id: int
    delete_at: float


async def schedule_message_autodelete(
    redis_client: Redis | None,
    *,
    chat_id: int,
    message_id: int,
    delay_seconds: int = 60,
    now_ts: float | None = None,
) -> None:
    """Persist a scheduled message deletion in Redis so it survives restarts."""
    if redis_client is None:
        return
    current = now_ts if now_ts is not None else time.time()
    delete_at = current + delay_seconds
    entry = AutoDeleteEntry(chat_id=chat_id, message_id=message_id, delete_at=delete_at)
    await cast(
        Awaitable[int],
        redis_client.zadd(AUTODELETE_ZSET_KEY, {entry.model_dump_json(): delete_at}),
    )


async def fetch_due_autodeletes(
    redis_client: Redis | None,
    *,
    now_ts: float | None = None,
) -> list[tuple[str, AutoDeleteEntry]]:
    """Fetch due auto-delete entries WITHOUT deleting them from Redis yet."""
    if redis_client is None:
        return []
    current = now_ts if now_ts is not None else time.time()
    raw_items = await cast(
        Awaitable[list[str]],
        redis_client.zrangebyscore(AUTODELETE_ZSET_KEY, "-inf", current),
    )
    if not raw_items:
        return []
    entries: list[tuple[str, AutoDeleteEntry]] = []
    for raw in raw_items:
        raw_str = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        try:
            entries.append((raw_str, AutoDeleteEntry.model_validate_json(raw_str)))
        except Exception:
            await ack_autodelete(redis_client, raw_str)
    return entries


async def ack_autodelete(redis_client: Redis | None, raw_member: str) -> None:
    """Remove a processed or permanently invalid auto-delete entry from Redis."""
    if redis_client is None:
        return
    await cast(Awaitable[int], redis_client.zrem(AUTODELETE_ZSET_KEY, raw_member))


async def reschedule_autodelete(
    redis_client: Redis | None,
    raw_member: str,
    *,
    delay_seconds: float,
    now_ts: float | None = None,
) -> None:
    """Defer retry of a transiently failed auto-delete entry in Redis ZSET."""
    if redis_client is None:
        return
    current = now_ts if now_ts is not None else time.time()
    await cast(
        Awaitable[int],
        redis_client.zadd(AUTODELETE_ZSET_KEY, {raw_member: current + max(1.0, delay_seconds)}),
    )


async def pop_due_autodeletes(
    redis_client: Redis | None,
    *,
    now_ts: float | None = None,
) -> list[AutoDeleteEntry]:
    """Atomically fetch and remove due auto-delete entries from Redis."""
    if redis_client is None:
        return []
    current = now_ts if now_ts is not None else time.time()
    raw_items = await cast(
        Awaitable[list[str]],
        redis_client.zrangebyscore(AUTODELETE_ZSET_KEY, "-inf", current),
    )
    if not raw_items:
        return []
    await cast(
        Awaitable[int],
        redis_client.zrem(AUTODELETE_ZSET_KEY, *raw_items),
    )
    entries: list[AutoDeleteEntry] = []
    for raw in raw_items:
        try:
            entries.append(AutoDeleteEntry.model_validate_json(raw))
        except Exception:
            continue
    return entries
