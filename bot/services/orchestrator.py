"""Concrete BotJobService orchestrator wiring DB repositories, Redis queue, and providers."""

import asyncio
import contextlib
import inspect
import time
from collections.abc import Coroutine
from typing import Any
from uuid import UUID, uuid4

from bot.middlewares.access_control import BANNED_USER_MESSAGE
from bot.services.job_facade import JobStatusSnapshot
from core.contracts.media import DiscoveryCountKind, DiscoveryResult, MediaFormat, MediaItem
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.logging import bind_request_context, current_request_id, get_logger
from core.providers.compatibility_registry import CompatibilityRegistry, assert_provider_available
from core.providers.registry import ProviderRegistry
from core.providers.webpage_fallback import expand_short_url_with_cache, is_pin_shortlink
from core.queue.circuit_breaker import ProviderCircuitBreaker
from core.queue.job_queue import (
    ProcessingTask,
    ProgressEvent,
    RedisJobQueue,
    get_disabled_providers,
)
from core.security.redactor import redact_url
from core.security.ssrf import SSRFError, validate_url
from core.security.url_normalizer import normalize_url
from database.models import Job
from database.repositories.job_repo import JobRepository
from database.repositories.user_repo import UserRepository, is_repo_user_banned

logger = get_logger("bot.services.orchestrator")


class OrchestratorJobService:
    """Implements BotJobService for production Telegram bot operation."""

    supports_direct_download: bool = True

    def __init__(
        self,
        *,
        user_repo: UserRepository,
        job_repo: JobRepository,
        queue: RedisJobQueue,
        registry: ProviderRegistry,
        max_concurrent_jobs_per_user: int = 2,
        max_queue_depth: int = 5_000,
        rate_limit_requests: int = 10,
        rate_limit_window_seconds: int = 60,
        discovery_cache_ttl_seconds: int = 900,
        enable_discovery_cache: bool = True,
        allow_non_standard_ports: bool = False,
        compat_registry: CompatibilityRegistry | None = None,
        circuit_breaker: ProviderCircuitBreaker | None = None,
    ) -> None:
        self._user_repo = user_repo
        self._job_repo = job_repo
        self._queue = queue
        self._registry = registry
        self._max_concurrent = max_concurrent_jobs_per_user
        self._max_queue_depth = max_queue_depth
        self._rate_limit_requests = rate_limit_requests
        self._rate_limit_window_seconds = rate_limit_window_seconds
        self._discovery_cache_ttl_seconds = discovery_cache_ttl_seconds
        self._enable_discovery_cache = enable_discovery_cache
        self._allow_non_standard_ports = allow_non_standard_ports
        self._compat_registry = compat_registry
        self._circuit_breaker = circuit_breaker
        self._discovery_ms_by_job: dict[str, float] = {}
        self._discovery_timings_by_job: dict[str, tuple[str, float, float, float]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _spawn_bg(self, coro: Coroutine[Any, Any, Any]) -> None:
        """Schedule non-critical DB/bookkeeping work off the latency-critical request path."""
        task: asyncio.Task[Any] = asyncio.create_task(coro)
        self._bg_tasks.add(task)

        def _on_done(done_task: asyncio.Task[Any]) -> None:
            self._bg_tasks.discard(done_task)
            if not done_task.cancelled():
                with contextlib.suppress(Exception):
                    exc = done_task.exception()
                    if exc is not None:
                        logger.debug("orchestrator_bg_task_error", error=str(exc))

        task.add_done_callback(_on_done)

    async def drain_background_tasks(self) -> None:
        """Await any pending background DB bookkeeping tasks (for graceful shutdown/tests)."""
        if self._bg_tasks:
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)

    async def _purge_job_records(
        self,
        *,
        job_id: str,
        url_hash: str | None = None,
        keep_cancel_flag: bool = False,
        keep_discovery_cache: bool = False,
    ) -> None:
        """Hard-delete DB job/media records and Redis keys without retaining history."""
        purge_db = getattr(self._job_repo, "purge_job", None)
        if callable(purge_db):
            with contextlib.suppress(Exception):
                res = purge_db(job_id=UUID(job_id))
                if inspect.isawaitable(res):
                    await res
        purge_redis = getattr(self._queue, "purge_job_artifacts", None)
        if callable(purge_redis):
            with contextlib.suppress(Exception):
                res = purge_redis(
                    job_id=job_id,
                    url_hash=url_hash,
                    keep_cancel_flag=keep_cancel_flag,
                    keep_discovery_cache=keep_discovery_cache,
                )
                if inspect.isawaitable(res):
                    await res

    async def _ensure_user_not_banned(self, user_id: int) -> None:
        if await is_repo_user_banned(self._user_repo, user_id):
            raise MediaSaveoError(
                ErrorCode.ACCESS_RESTRICTED,
                f"User {user_id} is banned.",
                user_message=BANNED_USER_MESSAGE,
            )

    async def _ensure_provider_available(
        self,
        url: str,
        *,
        adapter_id: str | None = None,
    ) -> None:
        disabled = await get_disabled_providers(getattr(self._queue, "_redis", None))
        assert_provider_available(
            url,
            adapter_id=adapter_id,
            compat_registry=self._compat_registry,
            circuit_breaker=self._circuit_breaker,
            disabled_providers=disabled,
        )

    async def preflight_intake(
        self,
        *,
        user_id: int,
        url: str,
        check_rate_limit: bool = True,
    ) -> None:
        """Run ban, SSRF/URL validation, provider-disable, and rate-limit checks before UI msgs."""
        await self._ensure_user_not_banned(user_id)
        try:
            await validate_url(
                url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            normalize_url(url)
        except SSRFError as exc:
            code = (
                ErrorCode.INVALID_URL
                if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
                else ErrorCode.UNSAFE_DESTINATION
            )
            raise MediaSaveoError(code, str(exc)) from exc
        except ValueError as exc:
            raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc

        await self._ensure_provider_available(url)
        await self._check_rate_limit_and_backpressure(
            user_id,
            consume_rate_limit=check_rate_limit,
        )

    async def _check_rate_limit_and_backpressure(
        self,
        user_id: int,
        *,
        consume_rate_limit: bool = True,
    ) -> None:
        if consume_rate_limit:
            rate_fn = getattr(self._queue, "check_user_rate_limit", None)
            if callable(rate_fn):
                res = rate_fn(
                    user_id=user_id,
                    max_requests=self._rate_limit_requests,
                    window_seconds=self._rate_limit_window_seconds,
                )
                allowed = await res if inspect.isawaitable(res) else res
                if allowed is False:
                    raise MediaSaveoError(
                        ErrorCode.PROCESSING_FAILED,
                        "Per-user rate limit exceeded.",
                        user_message=(
                            "Too many requests right now. Please wait a moment and try again."
                        ),
                    )

        overload_fn = getattr(self._queue, "is_queue_overloaded", None)
        if callable(overload_fn):
            res = overload_fn(self._max_queue_depth)
            overloaded = await res if inspect.isawaitable(res) else res
            if overloaded is True:
                raise MediaSaveoError(
                    ErrorCode.SOURCE_UNAVAILABLE,
                    "Global queue depth cap reached.",
                    user_message="Server busy, please try again in a moment.",
                )

    async def _list_active_safe(self, user_id: int) -> list[Job]:
        res = self._job_repo.list_active_user_jobs(user_id=user_id)
        if inspect.isawaitable(res):
            return await res
        return []

    async def _is_cancelled_safe(self, job_id: str) -> bool:
        res = self._queue.is_cancelled(job_id)
        if inspect.isawaitable(res):
            return bool(await res)
        return False

    async def supersede_user_jobs(
        self,
        *,
        user_id: int,
        exclude_job_id: str | None = None,
        publish_events: bool = True,
    ) -> list[str]:
        """Cancel/supersede any active jobs for user_id so only their latest link proceeds."""
        active = await self._list_active_safe(user_id)
        superseded: list[str] = []
        seen_ids: set[str] = set()
        for job in active:
            jid = str(job.id)
            if exclude_job_id is not None and jid == exclude_job_id:
                continue
            seen_ids.add(jid)
            with contextlib.suppress(Exception):
                sup_res = self._queue.request_cancel(jid, reason="superseded")
                if inspect.isawaitable(sup_res):
                    await sup_res
            await self._purge_job_records(
                job_id=jid,
                url_hash=getattr(job, "url_hash", None),
                keep_cancel_flag=True,
            )
            with contextlib.suppress(Exception):
                rel_res = self._queue.release_user_slot(user_id=user_id, job_id=jid)
                if inspect.isawaitable(rel_res):
                    await rel_res
            if publish_events and job.status_message_id:
                with contextlib.suppress(Exception):
                    pub_res = self._queue.publish_progress(
                        ProgressEvent(
                            job_id=jid,
                            chat_id=job.chat_id,
                            message_id=job.status_message_id,
                            stage="Superseded",
                            detail="Superseded by your newer link. Only the latest link runs.",
                            completed=True,
                        )
                    )
                    if inspect.isawaitable(pub_res):
                        await pub_res
            superseded.append(jid)

        list_redis_active = getattr(self._queue, "list_active_user_jobs", None)
        get_meta_fn = getattr(self._queue, "get_active_job_meta", None)
        if callable(list_redis_active):
            with contextlib.suppress(Exception):
                raw_ids = list_redis_active(user_id=user_id)
                redis_jids = await raw_ids if inspect.isawaitable(raw_ids) else raw_ids
                for rjid in redis_jids or ():
                    jid = str(rjid)
                    if jid in seen_ids or (exclude_job_id is not None and jid == exclude_job_id):
                        continue
                    seen_ids.add(jid)
                    meta: dict[str, Any] | None = None
                    if callable(get_meta_fn):
                        meta_res = get_meta_fn(jid)
                        meta = await meta_res if inspect.isawaitable(meta_res) else meta_res
                    with contextlib.suppress(Exception):
                        sup_res = self._queue.request_cancel(jid, reason="superseded")
                        if inspect.isawaitable(sup_res):
                            await sup_res
                    await self._purge_job_records(
                        job_id=jid,
                        url_hash=meta.get("url_hash") if isinstance(meta, dict) else None,
                        keep_cancel_flag=True,
                    )
                    with contextlib.suppress(Exception):
                        rel_res = self._queue.release_user_slot(user_id=user_id, job_id=jid)
                        if inspect.isawaitable(rel_res):
                            await rel_res
                    if publish_events and isinstance(meta, dict) and meta.get("status_message_id"):
                        with contextlib.suppress(Exception):
                            pub_res = self._queue.publish_progress(
                                ProgressEvent(
                                    job_id=jid,
                                    chat_id=int(meta["chat_id"]),
                                    message_id=int(meta["status_message_id"]),
                                    stage="Superseded",
                                    detail=(
                                        "Superseded by your newer link. Only the latest link runs."
                                    ),
                                    completed=True,
                                )
                            )
                            if inspect.isawaitable(pub_res):
                                await pub_res
                    superseded.append(jid)
        return superseded

    async def start_discovery(
        self,
        *,
        user_id: int,
        chat_id: int,
        url: str,
        prefer_audio: bool = False,
        skip_rate_limit: bool = False,
    ) -> tuple[str, DiscoveryResult]:
        _ = prefer_audio
        t_start = time.perf_counter()
        await self._ensure_user_not_banned(user_id)
        await self._check_rate_limit_and_backpressure(
            user_id,
            consume_rate_limit=not skip_rate_limit,
        )
        await self._ensure_provider_available(url)
        await self._user_repo.upsert_user(user_id)

        t_val = time.perf_counter()
        try:
            await validate_url(
                url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            norm = normalize_url(url)
        except SSRFError as exc:
            code = (
                ErrorCode.INVALID_URL
                if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
                else ErrorCode.UNSAFE_DESTINATION
            )
            raise MediaSaveoError(code, str(exc)) from exc
        except ValueError as exc:
            raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc
        validate_ms = round((time.perf_counter() - t_val) * 1000.0, 2)

        await self.supersede_user_jobs(user_id=user_id)

        job_uuid = uuid4()
        job_id = str(job_uuid)
        req_id = bind_request_context(request_id=current_request_id(), job_id=job_id)
        t_db = time.perf_counter()
        await self._job_repo.create_job(
            job_id=job_uuid,
            user_id=user_id,
            chat_id=chat_id,
            raw_url_redacted=redact_url(url),
            normalized_url=norm.normalized_url,
            url_hash=norm.url_hash,
            status="DISCOVERING",
        )
        db_create_ms = round((time.perf_counter() - t_db) * 1000.0, 2)

        try:
            t_extract = time.perf_counter()
            cache_hit = False
            discovery: DiscoveryResult | None = None
            if self._enable_discovery_cache:
                get_cache_fn = getattr(self._queue, "get_cached_discovery", None)
                if callable(get_cache_fn):
                    res = get_cache_fn(norm.url_hash)
                    cached_val = await res if inspect.isawaitable(res) else res
                    if (
                        isinstance(cached_val, DiscoveryResult)
                        and cached_val.count_kind != DiscoveryCountKind.ZERO
                        and cached_val.items
                    ):
                        discovery = cached_val
                        cache_hit = True

            if discovery is None:
                if isinstance(self._registry, ProviderRegistry):
                    discovery = await self._registry.discover_with_fallback(norm.normalized_url)
                else:
                    adapter = self._registry.resolve(norm.normalized_url)
                    discovery = await adapter.discover(norm.normalized_url)
                if (
                    self._enable_discovery_cache
                    and discovery.count_kind != DiscoveryCountKind.ZERO
                    and discovery.items
                ):
                    set_cache_fn = getattr(self._queue, "set_cached_discovery", None)
                    if callable(set_cache_fn):
                        with contextlib.suppress(Exception):
                            cache_res = set_cache_fn(
                                norm.url_hash,
                                discovery,
                                ttl_seconds=self._discovery_cache_ttl_seconds,
                            )
                            if inspect.isawaitable(cache_res):
                                await cache_res

            measured_extract_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
            redirect_ms = (
                0.0 if cache_hit else round(float(getattr(discovery, "redirect_ms", 0.0) or 0.0), 2)
            )
            disc_extract_ms = float(getattr(discovery, "extract_ms", 0.0) or 0.0)
            extract_ms = (
                0.0
                if cache_hit
                else round(disc_extract_ms if disc_extract_ms > 0.0 else measured_extract_ms, 2)
            )
            if await self._is_cancelled_safe(job_id):
                raise MediaSaveoError(
                    ErrorCode.PROCESSING_FAILED,
                    "Job was superseded while discovering.",
                    user_message="Superseded by your newer link.",
                )
            if discovery.count_kind == DiscoveryCountKind.ZERO or not discovery.items:
                await self._purge_job_records(job_id=job_id, url_hash=norm.url_hash)
                db_save_ms = 0.0
            else:
                t_save = time.perf_counter()
                await self._job_repo.save_media_items(
                    job_id=job_uuid,
                    items=discovery.items,
                    provider_id=discovery.provider_id,
                )
                db_save_ms = round((time.perf_counter() - t_save) * 1000.0, 2)
            discovery_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
            if len(self._discovery_ms_by_job) >= 1000:
                self._discovery_ms_by_job.clear()
                self._discovery_timings_by_job.clear()
            self._discovery_ms_by_job[job_id] = discovery_ms
            self._discovery_timings_by_job[job_id] = (req_id, discovery_ms, redirect_ms, extract_ms)
            logger.info(
                "discovery_completed",
                request_id=req_id,
                job_id=job_id,
                provider_id=discovery.provider_id,
                count_kind=discovery.count_kind.value,
                cache_hit=cache_hit,
                validate_ms=validate_ms,
                redirect_ms=redirect_ms,
                extract_ms=extract_ms,
                db_ms=round(db_create_ms + db_save_ms, 2),
                discovery_ms=discovery_ms,
            )
            return job_id, discovery
        except MediaSaveoError:
            await self._purge_job_records(job_id=job_id, url_hash=norm.url_hash)
            raise
        except Exception:
            await self._purge_job_records(job_id=job_id, url_hash=norm.url_hash)
            raise

    async def get_discovery(self, job_id: str) -> DiscoveryResult | None:
        job = await self._job_repo.get_job_by_id(UUID(job_id))
        if job is None:
            return None

        items = [
            MediaItem(
                item_index=it.item_index,
                title=it.title,
                source_url=it.source_media_url,
                thumbnail_url=it.thumbnail_url,
                duration_seconds=it.duration_seconds,
                formats=[
                    MediaFormat.model_validate(f) for f in it.available_formats.get("formats", [])
                ],
            )
            for it in sorted(job.media_items, key=lambda x: x.item_index)
        ]
        if not items:
            count_kind = DiscoveryCountKind.ZERO
        elif len(items) == 1:
            count_kind = DiscoveryCountKind.SINGLE
        else:
            count_kind = DiscoveryCountKind.MULTIPLE

        return DiscoveryResult(
            provider_id=job.provider_id or "ytdlp",
            normalized_url=job.normalized_url,
            url_hash=job.url_hash,
            count_kind=count_kind,
            items=items,
            total_available_count=len(items),
        )

    async def enqueue_processing(
        self,
        *,
        user_id: int,
        chat_id: int,
        status_message_id: int,
        job_id: str,
        item_index: int,
        format_signature: str,
    ) -> None:
        await self._ensure_user_not_banned(user_id)
        if await self._is_cancelled_safe(job_id):
            await self._purge_job_records(job_id=job_id, keep_cancel_flag=True)
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "Job was cancelled or superseded.",
                user_message="This request was superseded by a newer link.",
            )
        owned_url_hash: str | None = None
        owned_res = self._job_repo.get_owned_job(job_id=UUID(job_id), user_id=user_id)
        if inspect.isawaitable(owned_res):
            owned = await owned_res
            if owned is not None:
                owned_url_hash = getattr(owned, "url_hash", None)
                if owned.status in {"CANCELLED", "FAILED", "COMPLETED"}:
                    await self._purge_job_records(
                        job_id=job_id,
                        url_hash=owned_url_hash,
                        keep_cancel_flag=True,
                    )
                    raise MediaSaveoError(
                        ErrorCode.PROCESSING_FAILED,
                        "Job is no longer active.",
                        user_message="This request was superseded by a newer link.",
                    )

        await self.supersede_user_jobs(user_id=user_id, exclude_job_id=job_id)

        overload_fn = getattr(self._queue, "is_queue_overloaded", None)
        if callable(overload_fn):
            res = overload_fn(self._max_queue_depth)
            overloaded = await res if inspect.isawaitable(res) else res
            if overloaded is True:
                await self._purge_job_records(job_id=job_id, url_hash=owned_url_hash)
                raise MediaSaveoError(
                    ErrorCode.SOURCE_UNAVAILABLE,
                    "Global queue depth cap reached.",
                    user_message="Server busy, please try again in a moment.",
                )

        acquired = await self._queue.try_acquire_user_slot(
            user_id=user_id,
            job_id=job_id,
            max_concurrent=self._max_concurrent,
        )
        if not acquired:
            await self._purge_job_records(job_id=job_id, url_hash=owned_url_hash)
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "Too many concurrent jobs.",
                user_message="You have reached the maximum concurrent jobs limit. Please wait.",
            )

        try:
            t_db_enq = time.perf_counter()
            await self._job_repo.update_status(
                job_id=UUID(job_id),
                status="QUEUED",
                status_message_id=status_message_id,
                selected_format_id=format_signature,
            )
            enq_db_ms = round((time.perf_counter() - t_db_enq) * 1000.0, 2)
            req_id_stored, disc_ms_stored, redir_ms_stored, ext_ms_stored = (
                self._discovery_timings_by_job.pop(
                    job_id,
                    (
                        current_request_id() or job_id,
                        self._discovery_ms_by_job.pop(job_id, 0.0),
                        0.0,
                        0.0,
                    ),
                )
            )
            disc_ms = self._discovery_ms_by_job.pop(job_id, disc_ms_stored)
            logger.info(
                "job_enqueue_processing",
                request_id=req_id_stored,
                job_id=job_id,
                format_signature=format_signature,
                db_ms=enq_db_ms,
            )
            await self._queue.enqueue_processing(
                ProcessingTask(
                    job_id=job_id,
                    user_id=user_id,
                    chat_id=chat_id,
                    status_message_id=status_message_id,
                    item_index=item_index,
                    format_signature=format_signature,
                    request_id=req_id_stored,
                    discovery_ms=disc_ms if disc_ms > 0.0 else None,
                    redirect_ms=redir_ms_stored,
                    extract_ms=ext_ms_stored,
                )
            )
        except Exception:
            with contextlib.suppress(Exception):
                rel_res = self._queue.release_user_slot(user_id=user_id, job_id=job_id)
                if inspect.isawaitable(rel_res):
                    await rel_res
            await self._purge_job_records(job_id=job_id, url_hash=owned_url_hash)
            raise

    async def enqueue_direct_download(
        self,
        *,
        user_id: int,
        chat_id: int,
        status_message_id: int,
        url: str,
        prefer_audio: bool = False,
        format_signature: str | None = None,
        skip_rate_limit: bool = False,
    ) -> str:
        """Skip pre-download discovery/DB waits and enqueue single-pass download directly."""
        return await self._enqueue_direct_task(
            user_id=user_id,
            chat_id=chat_id,
            status_message_id=status_message_id,
            url=url,
            prefer_audio=prefer_audio,
            format_signature=format_signature,
            skip_rate_limit=skip_rate_limit,
            supersede=True,
        )

    async def enqueue_inline_download(
        self,
        *,
        user_id: int,
        dump_chat_id: int,
        inline_message_id: str,
        url: str,
        prefer_audio: bool = False,
        format_signature: str | None = None,
    ) -> str:
        """Enqueue a background download for an uncached InlineQuery ChosenInlineResult."""
        return await self._enqueue_direct_task(
            user_id=user_id,
            chat_id=dump_chat_id,
            status_message_id=0,
            url=url,
            prefer_audio=prefer_audio,
            format_signature=format_signature,
            skip_rate_limit=False,
            supersede=False,
            inline_message_id=inline_message_id,
            inline_dump_chat_id=dump_chat_id,
        )

    async def _enqueue_direct_task(
        self,
        *,
        user_id: int,
        chat_id: int,
        status_message_id: int,
        url: str,
        prefer_audio: bool = False,
        format_signature: str | None = None,
        skip_rate_limit: bool = False,
        supersede: bool = True,
        inline_message_id: str | None = None,
        inline_dump_chat_id: int | None = None,
    ) -> str:
        await self._ensure_user_not_banned(user_id)
        await self._check_rate_limit_and_backpressure(
            user_id,
            consume_rate_limit=not skip_rate_limit,
        )
        await self._ensure_provider_available(url)

        try:
            await validate_url(
                url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            norm = normalize_url(url)
        except SSRFError as exc:
            code = (
                ErrorCode.INVALID_URL
                if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
                else ErrorCode.UNSAFE_DESTINATION
            )
            raise MediaSaveoError(code, str(exc)) from exc
        except ValueError as exc:
            raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc

        target_url = norm.normalized_url
        target_hash = norm.url_hash
        redirect_ms = 0.0
        redir_hit = False
        if is_pin_shortlink(target_url):
            t_redir = time.perf_counter()
            target_url, redir_hit = await expand_short_url_with_cache(
                target_url,
                allow_non_standard_ports=self._allow_non_standard_ports,
                redis_client=getattr(self._queue, "_redis", None),
            )
            redirect_ms = 0.0 if redir_hit else round((time.perf_counter() - t_redir) * 1000.0, 2)
            with contextlib.suppress(ValueError):
                target_hash = normalize_url(target_url).url_hash

        if supersede:
            await self.supersede_user_jobs(user_id=user_id)

        job_uuid = uuid4()
        job_id = str(job_uuid)
        req_id = bind_request_context(request_id=current_request_id(), job_id=job_id)
        redacted_title = redact_url(target_url)

        async def _upsert_bg() -> None:
            with contextlib.suppress(Exception):
                res = self._user_repo.upsert_user(user_id)
                if inspect.isawaitable(res):
                    await res

        self._spawn_bg(_upsert_bg())

        acquired = await self._queue.try_acquire_user_slot(
            user_id=user_id,
            job_id=job_id,
            max_concurrent=self._max_concurrent,
        )
        if not acquired:
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "Too many concurrent jobs.",
                user_message="You have reached the maximum concurrent jobs limit. Please wait.",
            )

        sig = format_signature or ("mp3_audio" if prefer_audio else "auto_720p_50mb")
        reg_fn = getattr(self._queue, "register_active_job", None)
        if callable(reg_fn):
            reg_res = reg_fn(
                job_id=job_id,
                user_id=user_id,
                chat_id=chat_id,
                title=redacted_title,
                stage="Queued",
                status_message_id=status_message_id,
                url_hash=target_hash,
            )
            if inspect.isawaitable(reg_res):
                await reg_res
        try:
            await self._queue.enqueue_processing(
                ProcessingTask(
                    job_id=job_id,
                    user_id=user_id,
                    chat_id=chat_id,
                    status_message_id=status_message_id,
                    item_index=0,
                    format_signature=sig,
                    request_id=req_id,
                    redirect_ms=redirect_ms,
                    direct_mode=True,
                    source_url=target_url,
                    url_hash=target_hash,
                    prefer_audio=prefer_audio,
                    cache_hit=redir_hit,
                    inline_message_id=inline_message_id,
                    inline_dump_chat_id=inline_dump_chat_id,
                )
            )
        except Exception:
            with contextlib.suppress(Exception):
                rel_res = self._queue.release_user_slot(user_id=user_id, job_id=job_id)
                if inspect.isawaitable(rel_res):
                    await rel_res
            await self._purge_job_records(
                job_id=job_id,
                url_hash=target_hash,
                keep_discovery_cache=True,
            )
            raise

        logger.info(
            "direct_download_enqueued",
            request_id=req_id,
            job_id=job_id,
            format_signature=sig,
            redirect_ms=redirect_ms,
            cache_hit=redir_hit,
            db_ms=0.0,
            inline=bool(inline_message_id),
        )
        return job_id

    async def cancel_job(self, *, user_id: int, job_id: str) -> bool:
        job = await self._job_repo.get_owned_job(job_id=UUID(job_id), user_id=user_id)
        get_meta_fn = getattr(self._queue, "get_active_job_meta", None)
        meta: dict[str, Any] | None = None
        if job is None and callable(get_meta_fn):
            meta_res = get_meta_fn(job_id)
            meta = await meta_res if inspect.isawaitable(meta_res) else meta_res
        if job is None and (not isinstance(meta, dict) or meta.get("user_id") != user_id):
            return False

        await self._queue.request_cancel(job_id)
        if job is not None:
            update_fn = getattr(self._job_repo, "update_status", None)
            if callable(update_fn):
                with contextlib.suppress(Exception):
                    upd = update_fn(job_id=UUID(job_id), status="CANCELLED")
                    if inspect.isawaitable(upd):
                        await upd
        url_hash = (
            getattr(job, "url_hash", None)
            if job is not None
            else (meta.get("url_hash") if isinstance(meta, dict) else None)
        )
        await self._purge_job_records(
            job_id=job_id,
            url_hash=url_hash,
            keep_cancel_flag=True,
        )
        await self._queue.release_user_slot(user_id=user_id, job_id=job_id)
        return True

    async def cancel_all_user_jobs(self, *, user_id: int) -> int:
        active = await self._job_repo.list_active_user_jobs(user_id=user_id)
        cancelled_ids: set[str] = set()
        for job in active:
            jid = str(job.id)
            cancelled_ids.add(jid)
            await self._queue.request_cancel(jid)
            await self._purge_job_records(
                job_id=jid,
                url_hash=getattr(job, "url_hash", None),
                keep_cancel_flag=True,
            )
            await self._queue.release_user_slot(user_id=user_id, job_id=jid)

        list_redis_ids = getattr(self._queue, "list_active_user_jobs", None)
        get_meta_fn = getattr(self._queue, "get_active_job_meta", None)
        if callable(list_redis_ids):
            redis_res = list_redis_ids(user_id=user_id)
            redis_jids = await redis_res if inspect.isawaitable(redis_res) else list(redis_res)
            for jid in redis_jids:
                if jid in cancelled_ids:
                    continue
                cancelled_ids.add(jid)
                url_hash = None
                if callable(get_meta_fn):
                    meta_res = get_meta_fn(jid)
                    meta = await meta_res if inspect.isawaitable(meta_res) else meta_res
                    if isinstance(meta, dict):
                        url_hash = meta.get("url_hash")
                await self._queue.request_cancel(jid)
                await self._purge_job_records(
                    job_id=jid,
                    url_hash=url_hash,
                    keep_cancel_flag=True,
                )
                await self._queue.release_user_slot(user_id=user_id, job_id=jid)
        return len(cancelled_ids)

    async def list_user_jobs(self, *, user_id: int) -> list[JobStatusSnapshot]:
        active = await self._job_repo.list_active_user_jobs(user_id=user_id)
        snapshots: dict[str, JobStatusSnapshot] = {
            str(job.id): JobStatusSnapshot(
                job_id=str(job.id),
                title=job.normalized_url,
                stage=job.status.title(),
            )
            for job in active
        }
        list_redis_ids = getattr(self._queue, "list_active_user_jobs", None)
        get_meta_fn = getattr(self._queue, "get_active_job_meta", None)
        if callable(list_redis_ids) and callable(get_meta_fn):
            redis_res = list_redis_ids(user_id=user_id)
            redis_jids = await redis_res if inspect.isawaitable(redis_res) else list(redis_res)
            for jid in redis_jids:
                if jid in snapshots:
                    continue
                meta_res = get_meta_fn(jid)
                meta = await meta_res if inspect.isawaitable(meta_res) else meta_res
                if isinstance(meta, dict):
                    snapshots[jid] = JobStatusSnapshot(
                        job_id=jid,
                        title=str(meta.get("title") or "Direct download"),
                        stage=str(meta.get("stage") or "Queued"),
                    )
        return list(snapshots.values())
