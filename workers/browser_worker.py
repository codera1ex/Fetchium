"""Isolated Playwright + Chromium discovery worker consuming queue:browser_discover."""

import asyncio
import contextlib
import inspect
import time
from uuid import UUID

from core.config import get_settings
from core.contracts.media import DiscoveryCountKind, DiscoveryResult
from core.errors.taxonomy import MediaSaveoError
from core.logging import (
    bind_request_context,
    clear_request_context,
    configure_logging,
    get_logger,
)
from core.providers.browser_adapter import BrowserDiscoveryAdapter
from core.queue.job_queue import (
    DEFAULT_STALE_MAX_AGE_SECONDS,
    DiscoveryTask,
    RedisJobQueue,
    is_request_stale,
)
from core.queue.redis_client import close_redis_client, get_redis_client_from_settings
from core.runtime import install_shutdown_signals
from database.repositories.job_repo import JobRepository
from database.session import create_session_factory, create_warm_engine_from_settings

logger = get_logger("workers.browser")


async def _purge_browser_records(
    *,
    job_repo: JobRepository,
    queue: RedisJobQueue,
    job_id: str,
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
            res = purge_redis(job_id=job_id, keep_cancel_flag=False)
            if inspect.isawaitable(res):
                await res


async def process_browser_discovery_task(
    task: DiscoveryTask,
    *,
    adapter: BrowserDiscoveryAdapter,
    job_repo: JobRepository,
    queue: RedisJobQueue,
    semaphore: asyncio.Semaphore | None = None,
    worker_started_at: float | None = None,
    stale_max_age_seconds: float = DEFAULT_STALE_MAX_AGE_SECONDS,
) -> DiscoveryResult | None:
    """Execute a single isolated browser discovery task with bounded concurrency."""
    t_start = time.perf_counter()
    queue_wait_ms = round(max(0.0, (time.time() - task.enqueued_at) * 1000.0), 2)
    req_id = bind_request_context(request_id=task.request_id or task.job_id, job_id=task.job_id)
    job_uuid = UUID(task.job_id)

    async def _run() -> DiscoveryResult | None:
        t_db_status = time.perf_counter()
        await job_repo.update_status(job_id=job_uuid, status="DISCOVERING")
        db_ms = (time.perf_counter() - t_db_status) * 1000.0
        try:
            t_extract = time.perf_counter()
            result = await adapter.discover(task.url)
            extract_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
            if result.count_kind == DiscoveryCountKind.ZERO or not result.items:
                await _purge_browser_records(job_repo=job_repo, queue=queue, job_id=task.job_id)
                return result
            t_db = time.perf_counter()
            await job_repo.save_media_items(
                job_id=job_uuid,
                items=result.items,
                provider_id=result.provider_id,
            )
            db_ms = round(db_ms + (time.perf_counter() - t_db) * 1000.0, 2)
            logger.info(
                "browser_discovery_task_completed",
                request_id=req_id,
                job_id=task.job_id,
                queue_wait_ms=queue_wait_ms,
                redirect_ms=round(float(getattr(result, "redirect_ms", 0.0) or 0.0), 2),
                extract_ms=extract_ms,
                db_ms=db_ms,
                total_ms=round((time.perf_counter() - t_start) * 1000.0, 2),
            )
            return result
        except MediaSaveoError:
            await _purge_browser_records(job_repo=job_repo, queue=queue, job_id=task.job_id)
            return None
        except Exception:
            await _purge_browser_records(job_repo=job_repo, queue=queue, job_id=task.job_id)
            raise

    try:
        if is_request_stale(
            task.enqueued_at,
            started_at=worker_started_at,
            max_age_seconds=stale_max_age_seconds,
        ):
            await _purge_browser_records(job_repo=job_repo, queue=queue, job_id=task.job_id)
            return None
        if await queue.is_cancelled(task.job_id):
            await _purge_browser_records(job_repo=job_repo, queue=queue, job_id=task.job_id)
            return None
        if semaphore is not None:
            async with semaphore:
                return await _run()
        return await _run()
    finally:
        clear_request_context()


async def run_browser_worker(*, max_concurrent_contexts: int = 2) -> None:
    """Run the isolated Playwright + Chromium discovery worker loop."""
    settings = get_settings()
    configure_logging(log_level=settings.log_level, log_format=settings.log_format)

    engine = await create_warm_engine_from_settings(settings)
    session_factory = create_session_factory(engine)
    job_repo = JobRepository(session_factory)
    redis_client = get_redis_client_from_settings(settings)
    queue = RedisJobQueue(redis_client)

    adapter = BrowserDiscoveryAdapter(
        allow_non_standard_ports=settings.allow_non_standard_ports,
        timeout_seconds=settings.playwright_timeout_seconds,
    )
    semaphore = asyncio.Semaphore(max_concurrent_contexts)

    stop_event = asyncio.Event()
    install_shutdown_signals(stop_event)

    worker_started_at = await queue.record_runtime_startup("browser")
    logger.info("browser_worker_started", max_concurrent_contexts=max_concurrent_contexts)
    try:
        while not stop_event.is_set():
            try:
                await queue.record_worker_heartbeat("browser")
                task = await queue.dequeue_browser_discovery(timeout_seconds=5)
                if task is not None and not stop_event.is_set():
                    await process_browser_discovery_task(
                        task,
                        adapter=adapter,
                        job_repo=job_repo,
                        queue=queue,
                        semaphore=semaphore,
                        worker_started_at=worker_started_at,
                        stale_max_age_seconds=float(settings.stale_request_max_age_seconds),
                    )
                elif task is not None:
                    await queue.enqueue_browser_discovery(task)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("browser_worker_loop_error")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=1.0)
    finally:
        await close_redis_client()
        await engine.dispose()
        logger.info("browser_worker_stopped")


if __name__ == "__main__":
    asyncio.run(run_browser_worker())
