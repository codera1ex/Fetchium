"""Async Redis client lifecycle helpers."""

from typing import TYPE_CHECKING, cast

from redis.asyncio import Redis

if TYPE_CHECKING:
    from core.config import Settings
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff
from redis.exceptions import (
    BusyLoadingError,
)
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
)
from redis.exceptions import (
    TimeoutError as RedisTimeoutError,
)

_redis_client: Redis | None = None


def create_redis_client(
    redis_url: str,
    *,
    max_connections: int = 100,
    socket_timeout: float = 15.0,
    socket_connect_timeout: float = 5.0,
    health_check_interval: int = 30,
) -> Redis:
    """Create a configured async Redis client with pooling, timeouts, and retries."""
    retry_policy = Retry(ExponentialBackoff(cap=1.0, base=0.05), 3)
    return cast(
        Redis,
        Redis.from_url(
            redis_url,
            decode_responses=True,
            max_connections=max_connections,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_connect_timeout,
            health_check_interval=health_check_interval,
            retry_on_timeout=True,
            retry=retry_policy,
            retry_on_error=[RedisConnectionError, RedisTimeoutError, BusyLoadingError],
        ),
    )


def get_redis_client(
    redis_url: str,
    *,
    max_connections: int = 100,
    socket_timeout: float = 15.0,
    socket_connect_timeout: float = 5.0,
    health_check_interval: int = 30,
) -> Redis:
    """Return or initialize the shared async Redis client."""
    global _redis_client
    if _redis_client is None:
        _redis_client = create_redis_client(
            redis_url,
            max_connections=max_connections,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_connect_timeout,
            health_check_interval=health_check_interval,
        )
    return _redis_client


def get_redis_client_from_settings(settings: "Settings") -> Redis:
    """Return or initialize the shared async Redis client tuned from Settings."""
    return get_redis_client(
        settings.redis_url,
        max_connections=settings.redis_max_connections,
        socket_timeout=settings.redis_socket_timeout_seconds,
        socket_connect_timeout=settings.redis_socket_connect_timeout_seconds,
        health_check_interval=settings.redis_health_check_interval_seconds,
    )


async def close_redis_client() -> None:
    """Close the shared async Redis client if initialized."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None
