"""Background discovery worker consuming queue:discover."""

import asyncio
import contextlib
import inspect
import time
from uuid import UUID

from core.config import get_settings
from core.contracts.media import DiscoveryCountKind, DiscoveryResult
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.logging import (
    bind_request_context,
    clear_request_context,
    configure_logging,
    get_logger,
)
from core.providers.compatibility_registry import CompatibilityRegistry, assert_provider_available
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.registry import ProviderRegistry
from core.providers.terabox_provider import (
    TeraboxProvider,
    is_terabox_url,
    normalize_terabox_url,
)
from core.providers.webpage_fallback import close_shared_http_client, set_redirect_cache_redis
from core.providers.ytdlp_adapter import YtDlpAdapter, log_ytdlp_js_startup_status
from core.queue.circuit_breaker import ProviderCircuitBreaker
from core.queue.job_queue import (
    DEFAULT_STALE_MAX_AGE_SECONDS,
    DiscoveryTask,
    RedisJobQueue,
    is_request_stale,
)
from core.queue.redis_client import close_redis_client, get_redis_client_from_settings
from core.runtime import install_shutdown_signals
from core.security.cookies import log_cookies_startup_status
from core.security.url_normalizer import normalize_url
from database.repositories.job_repo import JobRepository
from database.repositories.user_repo import UserRepository, is_repo_user_banned
from database.session import create_session_factory, create_warm_engine_from_settings

logger = get_logger("workers.discovery")


async def _purge_discovery_records(
    *,
    job_repo: JobRepository,
    queue: RedisJobQueue,
    job_id: str,
    url_hash: str | None = None,
    keep_cancel_flag: bool = False,
) -> None:
    """Hard-delete DB job/media records and Redis keys without retaining history."""
    purge_db = getattr(job_repo, "purge_job", None)
    if callable(purge_db):
        with contextlib.suppress(Exception):
            res = purge_db(job_id=UUID(job_id))
            if inspect.isawaitable(res):
                await res
    purge_redis = getattr(queue, "purge_job_artifacts", None)
    if callable(purge_redis):
        with contextlib.suppress(Exception):
            res = purge_redis(
                job_id=job_id,
                url_hash=url_hash,
                keep_cancel_flag=keep_cancel_flag,
            )
            if inspect.isawaitable(res):
                await res


async def process_discovery_task(
    task: DiscoveryTask,
    *,
    registry: ProviderRegistry,
    job_repo: JobRepository,
    queue: RedisJobQueue,
    user_repo: UserRepository | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    worker_started_at: float | None = None,
    stale_max_age_seconds: float = DEFAULT_STALE_MAX_AGE_SECONDS,
    discovery_cache_ttl_seconds: int = 900,
    enable_discovery_cache: bool = True,
) -> DiscoveryResult | None:
    """Execute a single discovery task and persist discovered media items until delivery."""
    t_start = time.perf_counter()
    queue_wait_ms = round(max(0.0, (time.time() - task.enqueued_at) * 1000.0), 2)
    req_id = bind_request_context(request_id=task.request_id or task.job_id, job_id=task.job_id)
    job_uuid = UUID(task.job_id)
    url_hash: str | None = None
    with contextlib.suppress(ValueError):
        url_hash = normalize_url(task.url).url_hash

    try:
        if is_request_stale(
            task.enqueued_at,
            started_at=worker_started_at,
            max_age_seconds=stale_max_age_seconds,
        ):
            await _purge_discovery_records(
                job_repo=job_repo,
                queue=queue,
                job_id=task.job_id,
                url_hash=url_hash,
            )
            return None
        if await queue.is_cancelled(task.job_id):
            await _purge_discovery_records(
                job_repo=job_repo,
                queue=queue,
                job_id=task.job_id,
                url_hash=url_hash,
            )
            return None

        if await is_repo_user_banned(user_repo, task.user_id):
            raise MediaSaveoError(
                ErrorCode.ACCESS_RESTRICTED,
                f"User {task.user_id} is banned.",
                user_message="🚫 Your account has been restricted from using this bot.",
            )

        get_disabled_fn = getattr(queue, "get_disabled_providers", None)
        disabled_providers: set[str] = set()
        if callable(get_disabled_fn):
            disabled_res = get_disabled_fn()
            disabled_providers = (
                await disabled_res if inspect.isawaitable(disabled_res) else set(disabled_res)
            )
        assert_provider_available(
            task.url,
            compat_registry=compat_registry,
            circuit_breaker=circuit_breaker,
            disabled_providers=disabled_providers,
        )

        t_db_status = time.perf_counter()
        await job_repo.update_status(job_id=job_uuid, status="DISCOVERING")
        db_ms = (time.perf_counter() - t_db_status) * 1000.0

        cache_hit = False
        result: DiscoveryResult | None = None
        t_extract = time.perf_counter()
        if enable_discovery_cache and url_hash is not None:
            get_cache = getattr(queue, "get_cached_discovery", None)
            if callable(get_cache):
                res = get_cache(url_hash)
                cached = await res if inspect.isawaitable(res) else res
                if (
                    isinstance(cached, DiscoveryResult)
                    and cached.count_kind != DiscoveryCountKind.ZERO
                    and cached.items
                ):
                    result = cached
                    cache_hit = True

        if result is None:
            if is_terabox_url(task.url):
                tb_url = normalize_terabox_url(task.url)
                tb_adapter = registry.get_by_id("terabox")
                result = await tb_adapter.discover(tb_url)
            elif isinstance(registry, ProviderRegistry):
                result = await registry.discover_with_fallback(task.url)
            else:
                adapter = registry.resolve(task.url)
                result = await adapter.discover(task.url)
            if (
                enable_discovery_cache
                and url_hash is not None
                and result.count_kind != DiscoveryCountKind.ZERO
                and result.items
            ):
                set_cache = getattr(queue, "set_cached_discovery", None)
                if callable(set_cache):
                    with contextlib.suppress(Exception):
                        cache_res = set_cache(
                            url_hash,
                            result,
                            ttl_seconds=discovery_cache_ttl_seconds,
                        )
                        if inspect.isawaitable(cache_res):
                            await cache_res
        measured_extract_ms = (time.perf_counter() - t_extract) * 1000.0
        redirect_ms = (
            0.0 if cache_hit else round(float(getattr(result, "redirect_ms", 0.0) or 0.0), 2)
        )
        result_extract_ms = float(getattr(result, "extract_ms", 0.0) or 0.0)
        extract_ms = (
            0.0
            if cache_hit
            else round(result_extract_ms if result_extract_ms > 0.0 else measured_extract_ms, 2)
        )

        if result.count_kind == DiscoveryCountKind.ZERO or not result.items:
            await _purge_discovery_records(
                job_repo=job_repo,
                queue=queue,
                job_id=task.job_id,
                url_hash=url_hash,
            )
            return result

        t_db = time.perf_counter()
        await job_repo.save_media_items(
            job_id=job_uuid,
            items=result.items,
            provider_id=result.provider_id,
        )
        db_ms = round(db_ms + (time.perf_counter() - t_db) * 1000.0, 2)
        discovery_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
        logger.info(
            "discovery_worker_task_completed",
            request_id=req_id,
            job_id=task.job_id,
            provider_id=result.provider_id,
            cache_hit=cache_hit,
            queue_wait_ms=queue_wait_ms,
            redirect_ms=redirect_ms,
            extract_ms=extract_ms,
            db_ms=db_ms,
            discovery_ms=discovery_ms,
            total_ms=round(queue_wait_ms + discovery_ms, 2),
        )
        return result
    except MediaSaveoError:
        await _purge_discovery_records(
            job_repo=job_repo,
            queue=queue,
            job_id=task.job_id,
            url_hash=url_hash,
        )
        return None
    except Exception:
        await _purge_discovery_records(
            job_repo=job_repo,
            queue=queue,
            job_id=task.job_id,
            url_hash=url_hash,
        )
        raise
    finally:
        clear_request_context()


async def run_discovery_worker(*, max_concurrent_discoveries: int = 4) -> None:
    """Run the discovery worker loop with bounded task concurrency."""
    settings = get_settings()
    configure_logging(log_level=settings.log_level, log_format=settings.log_format)
    log_cookies_startup_status(settings.operator_cookies_path, service_name="discovery_worker")
    log_ytdlp_js_startup_status(
        service_name="discovery_worker",
        has_po_token=bool(settings.operator_po_token),
        has_youtube_proxy=bool(settings.operator_youtube_proxy_url),
    )

    engine = await create_warm_engine_from_settings(settings)
    session_factory = create_session_factory(engine)
    job_repo = JobRepository(session_factory)
    user_repo = UserRepository(session_factory)
    compat_registry = CompatibilityRegistry.load_from_manifests()
    circuit_breaker = ProviderCircuitBreaker()
    redis_client = get_redis_client_from_settings(settings)
    set_redirect_cache_redis(redis_client)
    queue = RedisJobQueue(redis_client)

    registry = ProviderRegistry(
        [
            DirectMediaAdapter(
                allow_non_standard_ports=settings.allow_non_standard_ports,
                max_redirect_hops=settings.max_redirect_hops,
                max_file_size_bytes=settings.max_file_size_bytes,
            ),
            TeraboxProvider(
                operator_terabox_cookie=(
                    settings.operator_terabox_cookie.get_secret_value()
                    if settings.operator_terabox_cookie
                    else None
                ),
                operator_terabox_proxy_url=settings.operator_terabox_proxy_url,
                allow_non_standard_ports=settings.allow_non_standard_ports,
                max_redirect_hops=settings.max_redirect_hops,
                max_file_size_bytes=settings.max_file_size_bytes,
                download_timeout_seconds=settings.download_timeout_seconds,
            ),
            YtDlpAdapter(
                operator_cookies_path=settings.operator_cookies_path,
                operator_po_token=(
                    settings.operator_po_token.get_secret_value()
                    if settings.operator_po_token
                    else None
                ),
                operator_youtube_proxy_url=settings.operator_youtube_proxy_url,
                allow_non_standard_ports=settings.allow_non_standard_ports,
                download_timeout_seconds=settings.download_timeout_seconds,
                concurrent_fragments=settings.ytdlp_concurrent_fragments,
                http_chunk_size=settings.ytdlp_http_chunk_size,
                external_downloader=settings.ytdlp_external_downloader,
            ),
            GalleryDlAdapter(
                operator_cookies_path=settings.operator_cookies_path,
                allow_non_standard_ports=settings.allow_non_standard_ports,
            ),
        ],
        allow_non_standard_ports=settings.allow_non_standard_ports,
        max_redirect_hops=settings.max_redirect_hops,
    )

    semaphore = asyncio.Semaphore(max(1, max_concurrent_discoveries))
    in_flight: set[asyncio.Task[DiscoveryResult | None]] = set()

    async def _run_bounded(queued_task: DiscoveryTask) -> DiscoveryResult | None:
        async with semaphore:
            return await process_discovery_task(
                queued_task,
                registry=registry,
                job_repo=job_repo,
                queue=queue,
                user_repo=user_repo,
                compat_registry=compat_registry,
                circuit_breaker=circuit_breaker,
                worker_started_at=worker_started_at,
                stale_max_age_seconds=float(settings.stale_request_max_age_seconds),
                discovery_cache_ttl_seconds=settings.discovery_cache_ttl_seconds,
                enable_discovery_cache=True,
            )

    def _on_done(done_task: asyncio.Task[DiscoveryResult | None]) -> None:
        in_flight.discard(done_task)
        if not done_task.cancelled():
            exc = done_task.exception()
            if exc is not None:
                logger.error("discovery_background_task_failed", error=str(exc))

    stop_event = asyncio.Event()
    install_shutdown_signals(stop_event)

    worker_started_at = await queue.record_runtime_startup("discovery")
    logger.info("discovery_worker_started", max_concurrent_discoveries=max_concurrent_discoveries)
    try:
        while not stop_event.is_set():
            try:
                await queue.record_worker_heartbeat("discovery")
                task = await queue.dequeue_discovery(timeout_seconds=5)
                if task is not None and not stop_event.is_set():
                    bg = asyncio.create_task(_run_bounded(task))
                    in_flight.add(bg)
                    bg.add_done_callback(_on_done)
                elif task is not None:
                    await queue.enqueue_discovery(task)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("discovery_worker_loop_error")
                await asyncio.sleep(1.0)
    finally:
        if in_flight:
            with contextlib.suppress(Exception):
                await asyncio.wait(list(in_flight), timeout=10.0)
        for bg in list(in_flight):
            bg.cancel()
        if in_flight:
            with contextlib.suppress(Exception):
                await asyncio.gather(*in_flight, return_exceptions=True)
        with contextlib.suppress(Exception):
            tb_prov = registry.get_by_id("terabox")
            aclose_fn = getattr(tb_prov, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()
        await close_shared_http_client()
        await close_redis_client()
        await engine.dispose()
        logger.info("discovery_worker_stopped")


if __name__ == "__main__":
    asyncio.run(run_discovery_worker())
