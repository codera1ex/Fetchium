"""Short-token callback state store with TTL, ownership validation, and tap deduplication."""

import contextlib
import json
import secrets
import time
from collections.abc import Awaitable
from typing import Literal, Protocol, cast

from pydantic import BaseModel, Field
from redis.asyncio import Redis

from core.logging import current_request_id

CallbackAction = Literal["page", "item", "fmt", "back", "cancel", "noop", "alt"]


def job_tokens_key(job_id: str) -> str:
    """Redis set key tracking short callback tokens associated with a job."""
    return f"cb_job:{job_id}"


class CallbackPayload(BaseModel):
    """State bound to a short <64-byte callback token."""

    user_id: int
    job_id: str
    action: CallbackAction
    item_index: int | None = None
    format_signature: str | None = None
    page: int = Field(default=0, ge=0)
    version: int = Field(default=1, ge=1)
    request_id: str | None = None
    source_url: str | None = None


class CallbackStore(Protocol):
    """Protocol for storing and validating short callback tokens."""

    async def create_token(self, payload: CallbackPayload, *, ttl_seconds: int = 1800) -> str:
        """Store payload and return a short token string."""

    async def get_payload(self, token: str) -> CallbackPayload | None:
        """Retrieve payload for token, or None if expired/missing."""

    async def acquire_tap_lock(self, token: str, *, ttl_seconds: int = 3) -> bool:
        """Return True if this tap is the first within the dedup window."""


def make_callback_data(token: str) -> str:
    """Format callback_data strictly under Telegram's 64-byte limit."""
    data = f"cb:{token}"
    if len(data.encode("utf-8")) >= 64:
        raise ValueError("callback_data exceeds Telegram 64-byte limit.")
    return data


def parse_callback_token(callback_data: str | None) -> str | None:
    """Extract token from 'cb:<token>' callback_data, or return None."""
    if not callback_data or not callback_data.startswith("cb:"):
        return None
    token = callback_data[3:].strip()
    return token or None


class InMemoryCallbackStore:
    """In-memory TTL callback store for testing and single-instance polling."""

    def __init__(self) -> None:
        self._items: dict[str, tuple[float, CallbackPayload]] = {}
        self._locks: dict[str, float] = {}

    async def create_token(self, payload: CallbackPayload, *, ttl_seconds: int = 1800) -> str:
        req_id = payload.request_id or current_request_id()
        if req_id and payload.request_id is None:
            payload = payload.model_copy(update={"request_id": req_id})
        token = secrets.token_urlsafe(9)
        self._items[token] = (time.monotonic() + ttl_seconds, payload)
        return token

    async def get_payload(self, token: str) -> CallbackPayload | None:
        entry = self._items.get(token)
        if entry is None:
            return None
        expires_at, payload = entry
        if time.monotonic() > expires_at:
            self._items.pop(token, None)
            return None
        return payload

    async def acquire_tap_lock(self, token: str, *, ttl_seconds: int = 3) -> bool:
        now = time.monotonic()
        expires_at = self._locks.get(token)
        if expires_at is not None and now < expires_at:
            return False
        self._locks[token] = now + ttl_seconds
        return True


class RedisCallbackStore:
    """Redis-backed TTL callback store for multi-process production deployments."""

    def __init__(self, redis_client: Redis) -> None:
        self._redis = redis_client

    async def create_token(self, payload: CallbackPayload, *, ttl_seconds: int = 1800) -> str:
        req_id = payload.request_id or current_request_id()
        if req_id and payload.request_id is None:
            payload = payload.model_copy(update={"request_id": req_id})
        token = secrets.token_urlsafe(9)
        await self._redis.set(
            f"cb:{token}",
            payload.model_dump_json(),
            ex=ttl_seconds,
        )
        if payload.action != "alt" and hasattr(self._redis, "sadd"):
            tkey = job_tokens_key(payload.job_id)
            with contextlib.suppress(Exception):
                await cast(Awaitable[int], self._redis.sadd(tkey, token))
                if hasattr(self._redis, "expire"):
                    await self._redis.expire(tkey, ttl_seconds)
        return token

    async def purge_job_tokens(self, job_id: str) -> None:
        """Delete all callback tokens linked to job_id from Redis."""
        tkey = job_tokens_key(job_id)
        if hasattr(self._redis, "smembers") and hasattr(self._redis, "delete"):
            members = await cast(Awaitable[set[str]], self._redis.smembers(tkey))
            keys = [f"cb:{tok}" for tok in members] + [f"lock:cb:{tok}" for tok in members] + [tkey]
            if keys:
                await self._redis.delete(*keys)
        elif hasattr(self._redis, "delete"):
            await self._redis.delete(tkey)

    async def get_payload(self, token: str) -> CallbackPayload | None:
        raw = await self._redis.get(f"cb:{token}")
        if not raw:
            return None
        data = json.loads(raw)
        return CallbackPayload.model_validate(data)

    async def acquire_tap_lock(self, token: str, *, ttl_seconds: int = 3) -> bool:
        acquired = await self._redis.set(
            f"lock:cb:{token}",
            "1",
            ex=ttl_seconds,
            nx=True,
        )
        return bool(acquired)
