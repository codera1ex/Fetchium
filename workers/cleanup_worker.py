"""Scheduled orphan temp-directory reaper and 1-minute safety auto-delete worker."""

import asyncio
import contextlib
import shutil
import time
from pathlib import Path
from typing import Any

from aiogram import Bot
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNetworkError,
    TelegramRetryAfter,
)
from redis.asyncio import Redis

from core.config import get_settings
from core.delivery.auto_delete import (
    ack_autodelete,
    fetch_due_autodeletes,
    pop_due_autodeletes,
    reschedule_autodelete,
)
from core.delivery.auto_delete import pop_due_autodeletes as _default_pop_due_autodeletes
from core.logging import configure_logging, get_logger
from core.queue.job_queue import RedisJobQueue
from core.queue.redis_client import close_redis_client, get_redis_client_from_settings
from core.runtime import install_shutdown_signals
from database.repositories.cache_repo import MediaCacheRepository
from database.repositories.job_repo import JobRepository
from database.session import create_session_factory, create_warm_engine_from_settings

logger = get_logger("workers.cleanup")


def _workspace_last_activity_ts(workspace_dir: Path) -> float:
    """Return newest mtime among workspace_dir and any nested active download files."""
    latest = workspace_dir.stat().st_mtime
    with contextlib.suppress(OSError):
        for entry in workspace_dir.rglob("*"):
            with contextlib.suppress(OSError):
                entry_mtime = entry.stat().st_mtime
                if entry_mtime > latest:
                    latest = entry_mtime
    return latest


def reap_orphaned_workspaces(
    temp_root: Path,
    *,
    ttl_seconds: int = 3600,
    now_ts: float | None = None,
) -> int:
    """Delete job temp directories older than ttl_seconds and return count removed."""
    if not temp_root.exists() or not temp_root.is_dir():
        return 0

    current_ts = now_ts if now_ts is not None else time.time()
    removed = 0
    for child in temp_root.iterdir():
        if not child.is_dir():
            continue
        try:
            age = current_ts - _workspace_last_activity_ts(child)
            if age > ttl_seconds:
                shutil.rmtree(child, ignore_errors=True)
                removed += 1
        except OSError:
            continue
    return removed


def _is_terminal_delete_error(exc: TelegramBadRequest) -> bool:
    msg = str(exc).lower()
    return any(
        tok in msg
        for tok in (
            "message to delete not found",
            "message can't be deleted",
            "message identifier is not specified",
            "message_id_invalid",
            "chat not found",
        )
    )


async def process_due_autodeletes(bot: Bot, redis_client: Redis | None) -> int:
    """Delete due temporary messages and acknowledge in Redis only on success/terminal error."""
    if pop_due_autodeletes is not _default_pop_due_autodeletes:
        legacy_entries = await pop_due_autodeletes(redis_client)
        pairs: list[tuple[str | None, Any]] = [(None, e) for e in legacy_entries]
    else:
        pairs = list(await fetch_due_autodeletes(redis_client))
    deleted = 0
    for raw_member, entry in pairs:
        try:
            await bot.delete_message(chat_id=entry.chat_id, message_id=entry.message_id)
            if raw_member is not None:
                await ack_autodelete(redis_client, raw_member)
            deleted += 1
        except TelegramRetryAfter as exc:
            wait_sec = min(float(exc.retry_after) + 0.5, 10.0)
            await asyncio.sleep(wait_sec)
            try:
                await bot.delete_message(chat_id=entry.chat_id, message_id=entry.message_id)
                if raw_member is not None:
                    await ack_autodelete(redis_client, raw_member)
                deleted += 1
            except TelegramRetryAfter as retry_exc:
                if raw_member is not None:
                    await reschedule_autodelete(
                        redis_client,
                        raw_member,
                        delay_seconds=float(retry_exc.retry_after) + 1.0,
                    )
            except TelegramForbiddenError:
                if raw_member is not None:
                    await ack_autodelete(redis_client, raw_member)
            except TelegramBadRequest as bad_exc:
                if raw_member is not None:
                    if _is_terminal_delete_error(bad_exc):
                        await ack_autodelete(redis_client, raw_member)
                    else:
                        await reschedule_autodelete(redis_client, raw_member, delay_seconds=15.0)
            except TelegramNetworkError:
                if raw_member is not None:
                    await reschedule_autodelete(redis_client, raw_member, delay_seconds=15.0)
        except TelegramForbiddenError:
            if raw_member is not None:
                await ack_autodelete(redis_client, raw_member)
        except TelegramBadRequest as exc:
            if raw_member is not None:
                if _is_terminal_delete_error(exc):
                    await ack_autodelete(redis_client, raw_member)
                else:
                    await reschedule_autodelete(redis_client, raw_member, delay_seconds=15.0)
        except TelegramNetworkError:
            if raw_member is not None:
                await reschedule_autodelete(redis_client, raw_member, delay_seconds=15.0)
    return deleted


async def purge_orphaned_db_records(
    *,
    job_repo: JobRepository,
    cache_repo: MediaCacheRepository,
    queue: RedisJobQueue,
    max_age_seconds: int = 1800,
    media_cache_ttl_days: int = 7,
) -> tuple[int, int, int]:
    """Hard-delete orphaned jobs and expired cache entries while keeping valid file_ids."""
    jobs_purged = await job_repo.purge_orphaned_jobs(max_age_seconds=max_age_seconds)
    purge_expired_fn = getattr(cache_repo, "purge_expired_entries", None)
    if callable(purge_expired_fn):
        cache_rows_purged = int(await purge_expired_fn(ttl_days=media_cache_ttl_days))
    else:
        cache_rows_purged = 0
    redis_keys_purged = await queue.purge_stale_cache_keys(include_fileid_cache=False)
    return jobs_purged, cache_rows_purged, redis_keys_purged


async def run_cleanup_worker(interval_seconds: int = 900) -> None:
    """Periodically reap orphaned workspaces, stale DB/Redis metadata, and auto-deletes."""
    settings = get_settings()
    configure_logging(log_level=settings.log_level, log_format=settings.log_format)
    engine = await create_warm_engine_from_settings(settings)
    session_factory = create_session_factory(engine)
    job_repo = JobRepository(session_factory)
    cache_repo = MediaCacheRepository(session_factory)
    redis_client = get_redis_client_from_settings(settings)
    queue = RedisJobQueue(redis_client)
    bot = Bot(
        token=settings.bot_token.get_secret_value(),
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )

    stop_event = asyncio.Event()
    install_shutdown_signals(stop_event)

    logger.info("cleanup_worker_started", interval_seconds=interval_seconds)
    last_reap_at = 0.0
    try:
        while not stop_event.is_set():
            try:
                await process_due_autodeletes(bot, redis_client)
                now = time.monotonic()
                if (now - last_reap_at) >= interval_seconds:
                    removed = reap_orphaned_workspaces(
                        settings.job_temp_root,
                        ttl_seconds=settings.job_temp_ttl_seconds,
                    )
                    shm_root = Path("/dev/shm/mediasaveo/jobs")
                    if shm_root.exists():
                        removed += reap_orphaned_workspaces(
                            shm_root,
                            ttl_seconds=settings.job_temp_ttl_seconds,
                        )
                    if removed > 0:
                        logger.info("reaped_orphaned_workspaces", count=removed)

                    jobs_purged, cache_purged, redis_purged = await purge_orphaned_db_records(
                        job_repo=job_repo,
                        cache_repo=cache_repo,
                        queue=queue,
                        max_age_seconds=settings.job_temp_ttl_seconds,
                        media_cache_ttl_days=settings.media_cache_ttl_days,
                    )
                    if jobs_purged or cache_purged or redis_purged:
                        logger.info(
                            "purged_orphaned_metadata",
                            jobs=jobs_purged,
                            cache_rows=cache_purged,
                            redis_keys=redis_purged,
                        )
                    last_reap_at = now
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("cleanup_worker_loop_error")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=5.0)
    finally:
        await bot.session.close()
        await close_redis_client()
        await engine.dispose()
        logger.info("cleanup_worker_stopped")


if __name__ == "__main__":
    asyncio.run(run_cleanup_worker())
