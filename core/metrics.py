"""Privacy-safe aggregate daily counters and throughput telemetry in Redis."""

import contextlib
import time
from collections.abc import Awaitable
from datetime import UTC, datetime
from typing import cast

from redis.asyncio import Redis

_DAILY_TTL_SECONDS = 48 * 3600
_SPEED_TTL_SECONDS = 3600


def _day_key(now: datetime | None = None) -> str:
    dt = now or datetime.now(UTC)
    return dt.strftime("%Y-%m-%d")


async def record_daily_activity(
    redis_client: Redis | None,
    *,
    user_id: int | None = None,
    chat_id: int | None = None,
    is_group: bool = False,
) -> None:
    """Record daily unique user and group IDs in short-lived Redis sets (zero URLs/PII)."""
    if redis_client is None:
        return
    day = _day_key()
    with contextlib.suppress(Exception):
        if user_id is not None and user_id > 0:
            u_key = f"metrics:day:{day}:dau"
            await cast(Awaitable[int], redis_client.sadd(u_key, str(user_id)))
            await cast(Awaitable[bool], redis_client.expire(u_key, _DAILY_TTL_SECONDS))
        if is_group and chat_id is not None and chat_id < 0:
            g_key = f"metrics:day:{day}:active_groups"
            await cast(Awaitable[int], redis_client.sadd(g_key, str(chat_id)))
            await cast(Awaitable[bool], redis_client.expire(g_key, _DAILY_TTL_SECONDS))


async def record_daily_download(
    redis_client: Redis | None,
    *,
    success: bool,
    cache_hit: bool = False,
    is_group: bool = False,
) -> None:
    """Increment aggregate daily download success/failure, cache-hit, and group counters."""
    if redis_client is None:
        return
    day = _day_key()
    with contextlib.suppress(Exception):
        status_key = f"metrics:day:{day}:downloads_{'ok' if success else 'fail'}"
        await cast(Awaitable[int], redis_client.incr(status_key))
        await cast(Awaitable[bool], redis_client.expire(status_key, _DAILY_TTL_SECONDS))
        if success and cache_hit:
            hit_key = f"metrics:day:{day}:cache_hits"
            await cast(Awaitable[int], redis_client.incr(hit_key))
            await cast(Awaitable[bool], redis_client.expire(hit_key, _DAILY_TTL_SECONDS))
        if success and is_group:
            grp_key = f"metrics:day:{day}:group_downloads"
            await cast(Awaitable[int], redis_client.incr(grp_key))
            await cast(Awaitable[bool], redis_client.expire(grp_key, _DAILY_TTL_SECONDS))


async def record_transfer_speed(
    redis_client: Redis | None,
    *,
    bytes_count: int,
    duration_ms: float,
) -> None:
    """Store latest observed download/upload throughput sample (MB/s) for Admin telemetry."""
    if redis_client is None or bytes_count <= 0 or duration_ms <= 0:
        return
    mb_per_sec = round((bytes_count / 1_048_576.0) / max(duration_ms / 1000.0, 0.01), 2)
    payload = f"{mb_per_sec:.2f}|{int(time.time())}"
    with contextlib.suppress(Exception):
        await cast(
            Awaitable[bool],
            redis_client.set("metrics:net:recent_speed", payload, ex=_SPEED_TTL_SECONDS),
        )


async def read_daily_telemetry(redis_client: Redis | None) -> dict[str, int | float | None]:
    """Read aggregate daily user/group/download/speed metrics from Redis."""
    defaults: dict[str, int | float | None] = {
        "dau": 0,
        "daily_active_groups": 0,
        "downloads_ok": 0,
        "downloads_fail": 0,
        "cache_hits": 0,
        "group_downloads": 0,
        "recent_speed_mbps": None,
    }
    if redis_client is None:
        return defaults
    day = _day_key()
    with contextlib.suppress(Exception):
        dau_fn = getattr(redis_client, "scard", None)
        if callable(dau_fn):
            defaults["dau"] = int(await cast(Awaitable[int], dau_fn(f"metrics:day:{day}:dau")) or 0)
            defaults["daily_active_groups"] = int(
                await cast(Awaitable[int], dau_fn(f"metrics:day:{day}:active_groups")) or 0
            )
        get_fn = getattr(redis_client, "get", None)
        if callable(get_fn):
            ok_raw = await cast(Awaitable[str | None], get_fn(f"metrics:day:{day}:downloads_ok"))
            fail_raw = await cast(
                Awaitable[str | None], get_fn(f"metrics:day:{day}:downloads_fail")
            )
            hit_raw = await cast(Awaitable[str | None], get_fn(f"metrics:day:{day}:cache_hits"))
            grp_raw = await cast(
                Awaitable[str | None], get_fn(f"metrics:day:{day}:group_downloads")
            )
            spd_raw = await cast(Awaitable[str | None], get_fn("metrics:net:recent_speed"))
            defaults["downloads_ok"] = int(ok_raw) if ok_raw and ok_raw.isdigit() else 0
            defaults["downloads_fail"] = int(fail_raw) if fail_raw and fail_raw.isdigit() else 0
            defaults["cache_hits"] = int(hit_raw) if hit_raw and hit_raw.isdigit() else 0
            defaults["group_downloads"] = int(grp_raw) if grp_raw and grp_raw.isdigit() else 0
            if spd_raw and "|" in spd_raw:
                val_str, _ts = spd_raw.split("|", 1)
                with contextlib.suppress(ValueError):
                    defaults["recent_speed_mbps"] = round(float(val_str) * 8.0, 2)
    return defaults
