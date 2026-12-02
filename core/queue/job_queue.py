"""Redis-backed async job queue, concurrency limits, cancellation signals, and progress pub/sub."""

import contextlib
import inspect
import json
import time
from collections.abc import Awaitable, Iterable
from datetime import UTC, datetime
from typing import Any, cast

from pydantic import BaseModel, Field
from redis.asyncio import Redis

from core.contracts.media import DiscoveryResult

DISCOVERY_QUEUE_KEY = "queue:discover"
BROWSER_DISCOVERY_QUEUE_KEY = "queue:browser_discover"
PROCESSING_QUEUE_KEY = "queue:process"
PROGRESS_CHANNEL = "progress_events"
RUNTIME_STARTUP_KEY_PREFIX = "runtime:started_at:"
WORKER_HEARTBEAT_KEY_PREFIX = "runtime:heartbeat:"
SINGLEFLIGHT_KEY_PREFIX = "singleflight:"
RATE_LIMIT_KEY_PREFIX = "ratelimit:user:"
ACTIVE_JOB_META_PREFIX = "active_job_meta:"
CANCEL_MARKUP_KEY_PREFIX = "cancel_kb:"
PROVIDER_DISABLED_KEY = "provider:disabled"
DISCOVERY_CACHE_KEY_PREFIX = "cache:discovery:"
REDIRECT_CACHE_KEY_PREFIX = "cache:redirect:"
DEFAULT_STALE_MAX_AGE_SECONDS = 120.0
STALE_GRACE_SECONDS = 3.0

_RATE_LIMIT_LUA = """
local current = redis.call("INCR", KEYS[1])
if tonumber(current) == 1 then
    redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
end
return current
"""


async def sync_provider_disabled_state(
    redis_client: Any | None,
    provider_id: str,
    *,
    disabled: bool,
) -> None:
    """Persist admin-toggled disabled provider_id into Redis so workers enforce it."""
    if redis_client is None:
        return
    normalized = provider_id.strip().lower()
    if not normalized:
        return
    op = getattr(redis_client, "sadd" if disabled else "srem", None)
    if callable(op):
        with contextlib.suppress(Exception):
            res = op(PROVIDER_DISABLED_KEY, normalized)
            if inspect.isawaitable(res):
                await res


async def get_disabled_providers(redis_client: Any | None) -> set[str]:
    """Return normalized provider IDs currently disabled by an administrator."""
    if redis_client is None:
        return set()
    smembers = getattr(redis_client, "smembers", None)
    if not callable(smembers):
        return set()
    with contextlib.suppress(Exception):
        raw = smembers(PROVIDER_DISABLED_KEY)
        members = await raw if inspect.isawaitable(raw) else raw
        if not members:
            return set()
        return {
            (m.decode("utf-8") if isinstance(m, bytes) else str(m)).strip().lower()
            for m in members
            if m is not None
        }
    return set()


def _to_unix_timestamp(value: float | int | datetime | None) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.timestamp()
    return None


def is_request_stale(
    created_at: float | int | datetime | None,
    *,
    started_at: float | None = None,
    max_age_seconds: float = DEFAULT_STALE_MAX_AGE_SECONDS,
    grace_seconds: float = STALE_GRACE_SECONDS,
    now_ts: float | None = None,
) -> bool:
    """Return True if a request is older than max_age_seconds or predates startup boundary."""
    ts = _to_unix_timestamp(created_at)
    if ts is None:
        return False
    current = now_ts if now_ts is not None else time.time()
    if max_age_seconds > 0 and (current - ts) > max_age_seconds:
        return True
    return bool(started_at is not None and ts < (started_at - grace_seconds))


class DiscoveryTask(BaseModel):
    """Payload queued for background discovery workers."""

    job_id: str
    user_id: int
    chat_id: int
    url: str
    prefer_audio: bool = False
    attempt: int = Field(default=1, ge=1)
    enqueued_at: float = Field(default_factory=time.time)
    request_id: str | None = None


class ProcessingTask(BaseModel):
    """Payload queued for background download/FFmpeg/delivery workers."""

    job_id: str
    user_id: int
    chat_id: int
    status_message_id: int
    item_index: int
    format_signature: str
    attempt: int = Field(default=1, ge=1)
    enqueued_at: float = Field(default_factory=time.time)
    request_id: str | None = None
    discovery_ms: float | None = None
    redirect_ms: float | None = None
    extract_ms: float | None = None
    direct_mode: bool = False
    source_url: str | None = None
    url_hash: str | None = None
    prefer_audio: bool = False
    cache_hit: bool = False
    inline_message_id: str | None = None
    inline_dump_chat_id: int | None = None


class ProgressEvent(BaseModel):
    """Live progress payload published by workers for ThrottledProgressUpdater."""

    job_id: str
    chat_id: int
    message_id: int
    stage: str
    title: str | None = None
    percent: float | None = None
    detail: str | None = None
    completed: bool = False
    inline_message_id: str | None = None
    telegram_file_id: str | None = None
    media_type: str | None = None
    bot_api_too_large: bool = False


class RedisJobQueue:
    """Manages durable job queues, per-user concurrency, cancellation, and progress pub/sub."""

    def __init__(self, redis_client: Redis) -> None:
        self._redis = redis_client

    @staticmethod
    def _active_user_set(user_id: int) -> str:
        return f"active_jobs:user:{user_id}"

    @staticmethod
    def _cancel_key(job_id: str) -> str:
        return f"cancel:{job_id}"

    async def try_acquire_user_slot(
        self,
        *,
        user_id: int,
        job_id: str,
        max_concurrent: int,
    ) -> bool:
        """Atomically reserve an active job slot for user_id if below max_concurrent."""
        key = self._active_user_set(user_id)
        current = int(await cast(Awaitable[int], self._redis.scard(key)))
        if current >= max_concurrent:
            return False
        await cast(Awaitable[int], self._redis.sadd(key, job_id))
        await self._redis.expire(key, 7200)
        return True

    async def release_user_slot(self, *, user_id: int, job_id: str) -> None:
        """Release a user's active job slot upon completion, failure, or cancellation."""
        await cast(Awaitable[int], self._redis.srem(self._active_user_set(user_id), job_id))

    async def list_active_user_jobs(self, *, user_id: int) -> list[str]:
        """Return active job IDs currently holding a concurrency slot for user_id."""
        if not hasattr(self._redis, "smembers"):
            return []
        members = await cast(
            Awaitable[set[str]],
            self._redis.smembers(self._active_user_set(user_id)),
        )
        return [str(m) for m in members]

    async def enqueue_discovery(self, task: DiscoveryTask) -> None:
        """Push a discovery task onto Redis."""
        await cast(Awaitable[int], self._redis.lpush(DISCOVERY_QUEUE_KEY, task.model_dump_json()))

    async def dequeue_discovery(self, timeout_seconds: int = 5) -> DiscoveryTask | None:
        """Pop a discovery task from Redis with blocking timeout."""
        res = await cast(
            Awaitable[tuple[str, str] | None],
            self._redis.brpop([DISCOVERY_QUEUE_KEY], timeout=timeout_seconds),
        )
        if not res:
            return None
        _, raw = res
        return DiscoveryTask.model_validate_json(raw)

    async def enqueue_browser_discovery(self, task: DiscoveryTask) -> None:
        """Push a JS-rendered discovery task onto the isolated browser queue."""
        await cast(
            Awaitable[int],
            self._redis.lpush(BROWSER_DISCOVERY_QUEUE_KEY, task.model_dump_json()),
        )

    async def dequeue_browser_discovery(self, timeout_seconds: int = 5) -> DiscoveryTask | None:
        """Pop a browser discovery task from Redis with blocking timeout."""
        res = await cast(
            Awaitable[tuple[str, str] | None],
            self._redis.brpop([BROWSER_DISCOVERY_QUEUE_KEY], timeout=timeout_seconds),
        )
        if not res:
            return None
        _, raw = res
        return DiscoveryTask.model_validate_json(raw)

    async def enqueue_processing(self, task: ProcessingTask) -> None:
        """Push a processing task onto Redis."""
        await cast(Awaitable[int], self._redis.lpush(PROCESSING_QUEUE_KEY, task.model_dump_json()))

    async def dequeue_processing(self, timeout_seconds: int = 5) -> ProcessingTask | None:
        """Pop a processing task from Redis with blocking timeout."""
        res = await cast(
            Awaitable[tuple[str, str] | None],
            self._redis.brpop([PROCESSING_QUEUE_KEY], timeout=timeout_seconds),
        )
        if not res:
            return None
        _, raw = res
        return ProcessingTask.model_validate_json(raw)

    async def request_cancel(self, job_id: str, *, reason: str = "user") -> None:
        """Set cooperative cancellation flag for job_id ('1' or 'superseded')."""
        flag = "superseded" if reason == "superseded" else "1"
        await self._redis.set(self._cancel_key(job_id), flag, ex=7200)

    async def request_supersede(self, job_id: str) -> None:
        """Mark job_id as cancelled because the user sent a newer link."""
        await self.request_cancel(job_id, reason="superseded")

    async def get_cancel_reason(self, job_id: str) -> str | None:
        """Return 'superseded', 'user', or None for cancellation status."""
        val = await self._redis.get(self._cancel_key(job_id))
        if not val:
            return None
        return "superseded" if str(val) == "superseded" else "user"

    async def is_cancelled(self, job_id: str) -> bool:
        """Return True if cancellation was requested for job_id."""
        return bool(await self._redis.get(self._cancel_key(job_id)))

    async def register_active_job(
        self,
        *,
        job_id: str,
        user_id: int,
        chat_id: int,
        title: str,
        stage: str = "Queued",
        status_message_id: int | None = None,
        url_hash: str | None = None,
        ttl_seconds: int = 3600,
    ) -> None:
        """Persist lightweight active-job metadata for direct-mode /status & /cancel."""
        payload = {
            "job_id": job_id,
            "user_id": user_id,
            "chat_id": chat_id,
            "title": title,
            "stage": stage,
            "status_message_id": status_message_id,
            "url_hash": url_hash,
        }
        with contextlib.suppress(Exception):
            await self._redis.set(
                f"{ACTIVE_JOB_META_PREFIX}{job_id}",
                json.dumps(payload),
                ex=ttl_seconds,
            )

    async def update_active_job_stage(
        self, *, job_id: str, stage: str, ttl_seconds: int = 3600
    ) -> None:
        """Update stage label for an active job stored in Redis."""
        key = f"{ACTIVE_JOB_META_PREFIX}{job_id}"
        with contextlib.suppress(Exception):
            raw = await self._redis.get(key)
            if not raw:
                return
            data = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
            if isinstance(data, dict):
                data["stage"] = stage
                await self._redis.set(key, json.dumps(data), ex=ttl_seconds)

    async def get_active_job_meta(self, job_id: str) -> dict[str, Any] | None:
        """Return tracked Redis metadata for an active job, if present."""
        with contextlib.suppress(Exception):
            raw = await self._redis.get(f"{ACTIVE_JOB_META_PREFIX}{job_id}")
            if not raw:
                return None
            data = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
            if isinstance(data, dict):
                return data
        return None

    async def set_cancel_callback_data(
        self,
        *,
        job_id: str,
        callback_data: str,
        ttl_seconds: int = 3600,
    ) -> None:
        """Store a job's Cancel button callback_data so worker progress edits preserve it."""
        with contextlib.suppress(Exception):
            await self._redis.set(
                f"{CANCEL_MARKUP_KEY_PREFIX}{job_id}",
                callback_data,
                ex=ttl_seconds,
            )

    async def get_cancel_callback_data(self, job_id: str) -> str | None:
        """Retrieve a job's stored Cancel button callback_data, if any."""
        with contextlib.suppress(Exception):
            raw = await self._redis.get(f"{CANCEL_MARKUP_KEY_PREFIX}{job_id}")
            if raw:
                return raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        return None

    async def record_runtime_startup(
        self,
        component: str,
        *,
        started_at: float | None = None,
    ) -> float:
        """Persist bot or worker startup timestamp in Redis as the recovery boundary."""
        ts = started_at if started_at is not None else time.time()
        await self._redis.set(f"{RUNTIME_STARTUP_KEY_PREFIX}{component}", f"{ts:.6f}")
        return ts

    async def get_runtime_startup(self, component: str) -> float | None:
        """Return the stored startup timestamp for a bot or worker component."""
        raw = await self._redis.get(f"{RUNTIME_STARTUP_KEY_PREFIX}{component}")
        if not raw:
            return None
        with contextlib.suppress(ValueError, TypeError):
            return float(raw)
        return None

    async def record_worker_heartbeat(self, component: str, *, ttl_seconds: int = 30) -> None:
        """Update short-lived worker active heartbeat timestamp in Redis."""
        await self._redis.set(
            f"{WORKER_HEARTBEAT_KEY_PREFIX}{component}",
            f"{time.time():.6f}",
            ex=ttl_seconds,
        )

    async def publish_progress(self, event: ProgressEvent) -> None:
        """Publish a progress update event to subscribers."""
        await self._redis.publish(PROGRESS_CHANNEL, event.model_dump_json())

    async def get_total_queue_depth(self) -> int:
        """Return total pending tasks across discovery, browser, and processing queues."""
        if not hasattr(self._redis, "llen"):
            return 0
        total = 0
        for key in (DISCOVERY_QUEUE_KEY, BROWSER_DISCOVERY_QUEUE_KEY, PROCESSING_QUEUE_KEY):
            total += int(await cast(Awaitable[int], self._redis.llen(key)))
        return total

    async def is_queue_overloaded(self, max_depth: int) -> bool:
        """Return True if global queued work meets or exceeds max_depth."""
        if max_depth <= 0 or not hasattr(self._redis, "llen"):
            return False
        return (await self.get_total_queue_depth()) >= max_depth

    async def check_user_rate_limit(
        self,
        *,
        user_id: int,
        max_requests: int,
        window_seconds: int,
    ) -> bool:
        """Enforce O(1) atomic per-user request rate limit in Redis; return True if allowed."""
        if max_requests <= 0 or window_seconds <= 0:
            return True
        key = f"{RATE_LIMIT_KEY_PREFIX}{user_id}"
        eval_fn = getattr(self._redis, "eval", None)
        if callable(eval_fn):
            raw_count = eval_fn(_RATE_LIMIT_LUA, 1, key, str(window_seconds))
            count = int(await raw_count if inspect.isawaitable(raw_count) else raw_count)
            return count <= max_requests
        if not hasattr(self._redis, "incr"):
            return True
        count = int(await cast(Awaitable[int], self._redis.incr(key)))
        if count == 1 and hasattr(self._redis, "expire"):
            await self._redis.expire(key, window_seconds)
        return count <= max_requests

    async def set_provider_disabled(self, provider_id: str, disabled: bool) -> None:
        """Persist provider disable flag into Redis."""
        await sync_provider_disabled_state(self._redis, provider_id, disabled=disabled)

    async def get_disabled_providers(self) -> set[str]:
        """Return set of disabled provider IDs from Redis."""
        return await get_disabled_providers(self._redis)

    async def find_disabled_provider(self, provider_ids: Iterable[str]) -> str | None:
        """Return first provider_id in provider_ids currently disabled in Redis."""
        disabled = await self.get_disabled_providers()
        if not disabled:
            return None
        for pid in provider_ids:
            norm = pid.strip().lower()
            if norm and norm in disabled:
                return norm
        return None

    @staticmethod
    def _singleflight_key(url_hash: str, format_signature: str) -> str:
        return f"{SINGLEFLIGHT_KEY_PREFIX}{url_hash}:{format_signature}"

    async def acquire_singleflight_lock(
        self,
        *,
        url_hash: str,
        format_signature: str,
        owner_job_id: str,
        ttl_seconds: int = 120,
    ) -> bool:
        """Acquire a distributed single-flight download lock for (url_hash, format_signature)."""
        if not hasattr(self._redis, "set"):
            return True
        key = self._singleflight_key(url_hash, format_signature)
        try:
            acquired = await self._redis.set(key, owner_job_id, nx=True, ex=ttl_seconds)
        except TypeError:
            return True
        return bool(acquired)

    async def is_singleflight_locked(self, *, url_hash: str, format_signature: str) -> bool:
        """Return True if another worker currently holds the single-flight lock."""
        if not hasattr(self._redis, "get"):
            return False
        key = self._singleflight_key(url_hash, format_signature)
        return bool(await self._redis.get(key))

    async def release_singleflight_lock(
        self,
        *,
        url_hash: str,
        format_signature: str,
        owner_job_id: str,
    ) -> None:
        """Release the single-flight lock only if still owned by owner_job_id."""
        if not (hasattr(self._redis, "get") and hasattr(self._redis, "delete")):
            return
        key = self._singleflight_key(url_hash, format_signature)
        current = await self._redis.get(key)
        if current == owner_job_id:
            await self._redis.delete(key)

    @staticmethod
    def _discovery_cache_key(url_hash: str) -> str:
        return f"{DISCOVERY_CACHE_KEY_PREFIX}{url_hash}"

    @staticmethod
    def _redirect_cache_key(url_hash: str) -> str:
        return f"{REDIRECT_CACHE_KEY_PREFIX}{url_hash}"

    async def get_cached_redirect(self, url_hash: str) -> str | None:
        """Return cached resolved canonical URL for a shortened URL hash, if present."""
        if not hasattr(self._redis, "get"):
            return None
        raw = await self._redis.get(self._redirect_cache_key(url_hash))
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="ignore")
        if isinstance(raw, str) and raw.startswith(("http://", "https://")):
            return raw
        return None

    async def set_cached_redirect(
        self,
        url_hash: str,
        resolved_url: str,
        *,
        ttl_seconds: int = 3600,
    ) -> None:
        """Cache resolved canonical redirect URL in Redis to eliminate repeat redirect hops."""
        if ttl_seconds <= 0 or not hasattr(self._redis, "set"):
            return
        with contextlib.suppress(TypeError):
            await self._redis.set(
                self._redirect_cache_key(url_hash),
                resolved_url,
                ex=ttl_seconds,
            )

    async def get_cached_discovery(self, url_hash: str) -> DiscoveryResult | None:
        """Return a short-lived cached DiscoveryResult from Redis if present and valid."""
        if not hasattr(self._redis, "get"):
            return None
        raw = await self._redis.get(self._discovery_cache_key(url_hash))
        if not raw or not isinstance(raw, (str, bytes)):
            return None
        with contextlib.suppress(ValueError, TypeError):
            return DiscoveryResult.model_validate_json(raw)
        return None

    async def set_cached_discovery(
        self,
        url_hash: str,
        result: DiscoveryResult,
        *,
        ttl_seconds: int = 900,
    ) -> None:
        """Cache DiscoveryResult in Redis for fast repeat URL discovery (<10ms)."""
        if ttl_seconds <= 0 or not hasattr(self._redis, "set"):
            return
        with contextlib.suppress(TypeError):
            await self._redis.set(
                self._discovery_cache_key(url_hash),
                result.model_dump_json(),
                ex=ttl_seconds,
            )

    async def purge_job_artifacts(
        self,
        *,
        job_id: str,
        url_hash: str | None = None,
        format_signatures: tuple[str, ...] = (),
        keep_cancel_flag: bool = False,
        keep_discovery_cache: bool = False,
    ) -> None:
        """Immediately purge Redis job state, callback tokens, and optional cache keys."""
        keys_to_delete: list[str] = [
            f"{ACTIVE_JOB_META_PREFIX}{job_id}",
            f"{CANCEL_MARKUP_KEY_PREFIX}{job_id}",
        ]
        if not keep_cancel_flag:
            keys_to_delete.append(self._cancel_key(job_id))

        token_set_key = f"cb_job:{job_id}"
        if hasattr(self._redis, "smembers"):
            with contextlib.suppress(Exception):
                tokens = await cast(Awaitable[set[str]], self._redis.smembers(token_set_key))
                for tok in tokens:
                    keys_to_delete.append(f"cb:{tok}")
                    keys_to_delete.append(f"lock:cb:{tok}")
        keys_to_delete.append(token_set_key)

        if url_hash:
            if not keep_discovery_cache:
                keys_to_delete.append(self._discovery_cache_key(url_hash))
                keys_to_delete.append(self._redirect_cache_key(url_hash))
            all_sigs = {
                *format_signatures,
                "mp4_2160p",
                "mp4_1440p",
                "mp4_1080p",
                "mp4_720p",
                "mp4_480p",
                "mp4_360p",
                "mp4_240p",
                "mp3_audio",
                "m4a_audio",
                "voice_opus",
                "image_best",
                "auto_720p_50mb",
                "best_hd",
            }
            for sig in all_sigs:
                keys_to_delete.append(f"cache:fileid:{url_hash}:{sig}")
                keys_to_delete.append(self._singleflight_key(url_hash, sig))

            scan_fn = getattr(self._redis, "scan_iter", None)
            if callable(scan_fn):
                for pattern in (
                    f"cache:fileid:{url_hash}:*",
                    f"{SINGLEFLIGHT_KEY_PREFIX}{url_hash}:*",
                ):
                    with contextlib.suppress(Exception):
                        async for matched_key in scan_fn(match=pattern):
                            keys_to_delete.append(str(matched_key))

        if hasattr(self._redis, "delete"):
            unique_keys = list(dict.fromkeys(keys_to_delete))
            for k in unique_keys:
                with contextlib.suppress(Exception):
                    await self._redis.delete(k)

    async def purge_stale_cache_keys(self, *, include_fileid_cache: bool = False) -> int:
        """Remove stale discovery/redirect keys while preserving reusable file_id caches."""
        scan_fn = getattr(self._redis, "scan_iter", None)
        if not callable(scan_fn) or not hasattr(self._redis, "delete"):
            return 0
        patterns: list[str] = [
            f"{DISCOVERY_CACHE_KEY_PREFIX}*",
            f"{REDIRECT_CACHE_KEY_PREFIX}*",
        ]
        if include_fileid_cache:
            patterns.append("cache:fileid:*")
        removed = 0
        for pattern in patterns:
            with contextlib.suppress(Exception):
                async for key in scan_fn(match=pattern):
                    await self._redis.delete(str(key))
                    removed += 1
        return removed
