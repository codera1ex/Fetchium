"""Background processing worker: cache check, download, FFmpeg, delivery, and cleanup."""

import asyncio
import contextlib
import inspect
import shutil
import time
from pathlib import Path
from typing import Any
from uuid import UUID

from aiogram import Bot
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.types import InlineKeyboardMarkup

from bot.keyboards.media import build_post_delivery_keyboard
from bot.services.callback_store import RedisCallbackStore
from bot.services.delivery_transport import AiogramDeliveryTransport
from core.cache.media_cache import TwoTierMediaCache
from core.config import get_settings
from core.contracts.media import MediaFormat, OutputKind, ProcessedOutput, ProcessingRequest
from core.delivery.auto_delete import schedule_message_autodelete
from core.delivery.mtproto_client import (
    BotTokenMTProtoUploader,
    is_mtproto_configured,
    validate_mtproto_credentials,
)
from core.delivery.router import HybridDeliveryRouter, is_cache_bypass_url
from core.errors.taxonomy import ErrorCode, MediaSaveoError, get_user_safe_message
from core.logging import (
    bind_request_context,
    clear_request_context,
    configure_logging,
    get_logger,
)
from core.metrics import record_daily_download, record_transfer_speed
from core.processing.ffmpeg_processor import FFmpegProcessor
from core.processing.workspace import JobWorkspace, resolve_fast_temp_root, sanitize_filename
from core.providers.compatibility_registry import CompatibilityRegistry, assert_provider_available
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.providers.format_normalizer import select_fallback_format, select_group_auto_format
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.registry import ProviderRegistry
from core.providers.source_classifier import build_delivery_caption, classify_source
from core.providers.terabox_provider import TeraboxProvider
from core.providers.webpage_fallback import (
    close_shared_http_client,
    discover_webpage_fallback,
    is_instagram_url,
    is_pinterest_url,
    is_youtube_url,
    set_redirect_cache_redis,
)
from core.providers.ytdlp_adapter import (
    DEFAULT_AUDIO_FORMAT_SELECTOR,
    DEFAULT_DIRECT_720P_FORMAT_SELECTOR,
    DEFAULT_HD_FORMAT_SELECTOR,
    YtDlpAdapter,
    log_ytdlp_js_startup_status,
)
from core.queue.circuit_breaker import ProviderCircuitBreaker
from core.queue.job_queue import (
    DEFAULT_STALE_MAX_AGE_SECONDS,
    ProcessingTask,
    ProgressEvent,
    RedisJobQueue,
    is_request_stale,
)
from core.queue.redis_client import close_redis_client, get_redis_client_from_settings
from core.runtime import install_shutdown_signals
from core.security.cookies import log_cookies_startup_status
from database.repositories.cache_repo import MediaCacheRepository
from database.repositories.group_repo import GroupRepository
from database.repositories.job_repo import JobRepository
from database.repositories.user_repo import UserRepository, is_repo_user_banned
from database.session import create_session_factory, create_warm_engine_from_settings

logger = get_logger("workers.processing")


class JobCancelledError(Exception):
    """Internal signal raised when a job is cancelled mid-execution."""


async def _delete_messages_after_delay(
    bot: Bot | None,
    *,
    chat_id: int,
    message_ids: tuple[int, ...],
    delay_seconds: int,
) -> None:
    """Delete temporary safety-rule messages after delay_seconds."""
    if bot is None or not message_ids:
        return
    await asyncio.sleep(delay_seconds)
    for mid in message_ids:
        with contextlib.suppress(TelegramBadRequest, TelegramForbiddenError):
            await bot.delete_message(chat_id=chat_id, message_id=mid)


async def process_media_task(
    task: ProcessingTask,
    *,
    job_repo: JobRepository,
    queue: RedisJobQueue,
    registry: ProviderRegistry,
    processor: FFmpegProcessor,
    delivery_router: HybridDeliveryRouter,
    temp_root: Path,
    max_file_size_bytes: int,
    cache_repo: MediaCacheRepository | None = None,
    group_repo: GroupRepository | None = None,
    user_repo: UserRepository | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    bot: Bot | None = None,
    autodelete_tasks: set[asyncio.Task[None]] | None = None,
    worker_started_at: float | None = None,
    stale_max_age_seconds: float = DEFAULT_STALE_MAX_AGE_SECONDS,
    singleflight_lock_ttl_seconds: int = 120,
    singleflight_wait_seconds: float = 15.0,
) -> None:
    """Execute a single download -> FFmpeg -> delivery job with guaranteed zero-retention purge."""
    job_uuid = UUID(task.job_id)
    pipeline_started = time.perf_counter()
    queue_wait_ms = round(max(0.0, (time.time() - task.enqueued_at) * 1000.0), 2)
    req_id = bind_request_context(request_id=task.request_id or task.job_id, job_id=task.job_id)
    last_emit_at = 0.0
    last_emit_stage = ""
    active_singleflight_key: tuple[str, str] | None = None
    release_sf = getattr(queue, "release_singleflight_lock", None)
    job_url_hash: str | None = None
    purged_signatures: list[str] = [task.format_signature]
    records_purged = False
    db_ms = 0.0
    redirect_ms = round(float(task.redirect_ms or 0.0), 2)
    extract_ms = round(float(task.extract_ms or 0.0), 2)
    bg_tasks: set[asyncio.Task[Any]] = set()
    used_cache_hit = bool(task.cache_hit)
    item_source_url = task.source_url or ""
    normalized_url = task.source_url or ""

    def _spawn_bg(coro: object) -> None:
        if not inspect.iscoroutine(coro):
            return
        bg: asyncio.Task[Any] = asyncio.create_task(coro)
        bg_tasks.add(bg)
        bg.add_done_callback(bg_tasks.discard)

    async def _purge_job_records() -> None:
        nonlocal records_purged, db_ms
        if records_purged:
            return
        records_purged = True
        bypass_url = next(
            (
                u
                for u in (normalized_url, item_source_url, task.source_url)
                if is_cache_bypass_url(u)
            ),
            None,
        )
        cache_source_url = (
            bypass_url or normalized_url or item_source_url or task.source_url or None
        )
        preserve_media_cache = bool(
            getattr(delivery_router, "_enable_cache_persistence", False)
        ) and not is_cache_bypass_url(cache_source_url)
        if not task.direct_mode:
            t_purge_db = time.perf_counter()
            purge_db = getattr(job_repo, "purge_job", None)
            if callable(purge_db):
                with contextlib.suppress(Exception):
                    res = purge_db(job_id=job_uuid)
                    if inspect.isawaitable(res):
                        await res
            if not preserve_media_cache and cache_repo is not None and job_url_hash is not None:
                purge_cache_fn = getattr(cache_repo, "purge_by_url_hash", None)
                if callable(purge_cache_fn):
                    with contextlib.suppress(Exception):
                        res = purge_cache_fn(url_hash=job_url_hash)
                        if inspect.isawaitable(res):
                            await res
            db_ms += (time.perf_counter() - t_purge_db) * 1000.0
        purge_redis = getattr(queue, "purge_job_artifacts", None)
        if callable(purge_redis):
            with contextlib.suppress(Exception):
                res = purge_redis(
                    job_id=task.job_id,
                    url_hash=None if preserve_media_cache else job_url_hash,
                    format_signatures=tuple(purged_signatures),
                    keep_cancel_flag=False,
                    keep_discovery_cache=True,
                )
                if inspect.isawaitable(res):
                    await res
        safe_jid = sanitize_filename(task.job_id, max_length=64)
        for root in {temp_root, Path("/dev/shm/mediasaveo/jobs")}:
            with contextlib.suppress(OSError):
                shutil.rmtree(root / safe_jid, ignore_errors=True)

    async def _emit(
        stage: str,
        *,
        title: str | None = None,
        percent: float | None = None,
        detail: str | None = None,
        completed: bool = False,
        telegram_file_id: str | None = None,
        media_type: str | None = None,
        bot_api_too_large: bool = False,
    ) -> None:
        nonlocal last_emit_at, last_emit_stage
        now = time.monotonic()
        if not completed and stage == last_emit_stage and (now - last_emit_at) < 2.5:
            return
        last_emit_at = now
        last_emit_stage = stage
        event = ProgressEvent(
            job_id=task.job_id,
            chat_id=task.chat_id,
            message_id=task.status_message_id,
            stage=stage,
            title=title,
            percent=percent,
            detail=detail,
            completed=completed,
            inline_message_id=task.inline_message_id if completed else None,
            telegram_file_id=telegram_file_id,
            media_type=media_type,
            bot_api_too_large=bot_api_too_large,
        )
        if completed:
            await queue.publish_progress(event)
        else:
            upd_stage = getattr(queue, "update_active_job_stage", None)
            if callable(upd_stage):
                _spawn_bg(upd_stage(job_id=task.job_id, stage=stage))
            _spawn_bg(queue.publish_progress(event))

    try:
        if is_request_stale(
            task.enqueued_at,
            started_at=worker_started_at,
            max_age_seconds=stale_max_age_seconds,
        ):
            stale_msg = (
                "This request expired while the bot or worker was offline/restarting. "
                "Please send the link again."
            )
            await _emit("Failed", detail=stale_msg, completed=True)
            return

        if await queue.is_cancelled(task.job_id):
            raise JobCancelledError()

        if await is_repo_user_banned(user_repo, task.user_id):
            raise MediaSaveoError(
                ErrorCode.ACCESS_RESTRICTED,
                f"User {task.user_id} is banned.",
                user_message="🚫 Your account has been restricted from using this bot.",
            )

        logger.info(
            "processing_task_received",
            request_id=req_id,
            job_id=task.job_id,
            user_id=task.user_id,
            format_signature=task.format_signature,
            direct_mode=task.direct_mode,
            queue_wait_ms=queue_wait_ms,
        )

        item_title = "Media"
        provider_id_hint: str | None = None
        available_formats: list[MediaFormat] = []
        selected_fmt: MediaFormat | None = None

        if task.direct_mode and task.source_url:
            job_url_hash = task.url_hash
            if task.format_signature == "mp3_audio" or task.prefer_audio:
                selected_fmt = MediaFormat(
                    format_id=DEFAULT_AUDIO_FORMAT_SELECTOR,
                    format_signature="mp3_audio",
                    label="MP3 Audio",
                    ext="mp3",
                    output_kind=OutputKind.AUDIO_MP3,
                    is_audio_only=True,
                )
            elif task.format_signature == "best_hd":
                selected_fmt = MediaFormat(
                    format_id=DEFAULT_HD_FORMAT_SELECTOR,
                    format_signature="best_hd",
                    label="Best HD",
                    ext="mp4",
                    output_kind=OutputKind.VIDEO_MP4,
                )
            else:
                selected_fmt = MediaFormat(
                    format_id=DEFAULT_DIRECT_720P_FORMAT_SELECTOR,
                    format_signature="mp4_720p",
                    label="720p Auto",
                    ext="mp4",
                    output_kind=OutputKind.VIDEO_MP4,
                )
        else:
            t_db_get = time.perf_counter()
            job = await job_repo.get_owned_job(job_id=job_uuid, user_id=task.user_id)
            db_ms += (time.perf_counter() - t_db_get) * 1000.0
            if job is None:
                logger.warning("processing_task_job_not_found", job_id=task.job_id)
                await _emit(
                    "Failed",
                    detail="Job record was not found. Please send the link again.",
                    completed=True,
                )
                return

            job_url_hash = getattr(job, "url_hash", None)
            normalized_url = job.normalized_url
            provider_id_hint = job.provider_id
            item = next((it for it in job.media_items if it.item_index == task.item_index), None)
            if item is None:
                raise MediaSaveoError(ErrorCode.NO_MEDIA_FOUND, "Selected media item not found.")

            item_title = item.title
            item_source_url = item.source_media_url
            raw_formats = item.available_formats.get("formats", [])
            available_formats = [MediaFormat.model_validate(f) for f in raw_formats]
            selected_fmt = next(
                (f for f in available_formats if f.format_signature == task.format_signature),
                None,
            )
            if (
                selected_fmt is None
                and task.format_signature == "mp4_720p"
                and not available_formats
            ):
                selected_fmt = MediaFormat(
                    format_id=DEFAULT_DIRECT_720P_FORMAT_SELECTOR,
                    format_signature="mp4_720p",
                    label="720p Auto",
                    ext="mp4",
                    output_kind=OutputKind.VIDEO_MP4,
                )

        if selected_fmt is None:
            raise MediaSaveoError(ErrorCode.FORMAT_UNAVAILABLE, "Selected format not available.")

        get_disabled_fn = getattr(queue, "get_disabled_providers", None)
        disabled_providers: set[str] = set()
        if callable(get_disabled_fn):
            disabled_res = get_disabled_fn()
            disabled_providers = (
                await disabled_res if inspect.isawaitable(disabled_res) else set(disabled_res)
            )
        target_for_check = item_source_url or normalized_url
        resolved_adapter_id = provider_id_hint
        if not resolved_adapter_id and target_for_check and hasattr(registry, "resolve"):
            with contextlib.suppress(Exception):
                resolved_adapter_id = registry.resolve(target_for_check).provider_id
        assert_provider_available(
            target_for_check,
            adapter_id=resolved_adapter_id,
            compat_registry=compat_registry,
            circuit_breaker=circuit_breaker,
            disabled_providers=disabled_providers,
        )

        classification = classify_source(
            normalized_url,
            provider_id=provider_id_hint,
        )
        caption = build_delivery_caption(item_title, classification)
        audio_caption = build_delivery_caption(
            item_title,
            classification,
            is_companion_audio=True,
        )
        delivered_msg_ids: list[int] = []

        async def _schedule_safety_autodelete() -> None:
            if classification.auto_delete_seconds is None or not delivered_msg_ids:
                return
            redis_conn = getattr(queue, "_redis", None)
            for mid in delivered_msg_ids:
                with contextlib.suppress(Exception):
                    await schedule_message_autodelete(
                        redis_conn,
                        chat_id=task.chat_id,
                        message_id=mid,
                        delay_seconds=classification.auto_delete_seconds,
                    )
            if bot is not None:
                t = asyncio.create_task(
                    _delete_messages_after_delay(
                        bot,
                        chat_id=task.chat_id,
                        message_ids=tuple(delivered_msg_ids),
                        delay_seconds=classification.auto_delete_seconds,
                    )
                )
                if autodelete_tasks is not None:
                    autodelete_tasks.add(t)
                    t.add_done_callback(autodelete_tasks.discard)

        bypass_source_url = next(
            (
                u
                for u in (normalized_url, item_source_url, task.source_url)
                if is_cache_bypass_url(u)
            ),
            None,
        )
        cache_source_url = (
            bypass_source_url or normalized_url or item_source_url or task.source_url or None
        )

        async def _try_deliver_cached_with_companion(fmt: MediaFormat) -> bool:
            if not job_url_hash:
                return False
            if task.inline_message_id:
                cache_obj = getattr(delivery_router, "_cache", None)
                if cache_obj is None or is_cache_bypass_url(cache_source_url):
                    return False
                cached_entry = await cache_obj.get(
                    url_hash=job_url_hash,
                    format_signature=fmt.format_signature,
                )
                if cached_entry is None:
                    return False
                await record_daily_download(
                    getattr(queue, "_redis", None),
                    success=True,
                    cache_hit=True,
                    is_group=False,
                )
                await _purge_job_records()
                await _emit(
                    "Completed",
                    title=item_title,
                    percent=100.0,
                    completed=True,
                    telegram_file_id=cached_entry.telegram_file_id,
                    media_type=cached_entry.media_type,
                )
                return True
            t_cache_up = time.perf_counter()
            cached_res = await delivery_router.try_deliver_cached(
                chat_id=task.chat_id,
                url_hash=job_url_hash,
                format_signature=fmt.format_signature,
                caption=caption,
                source_url=cache_source_url,
            )
            if cached_res is None:
                return False
            delivered_msg_ids.extend(cached_res.delivered_message_ids)
            if (
                not task.direct_mode
                and fmt.output_kind == OutputKind.VIDEO_MP4
                and not fmt.is_audio_only
            ):
                cached_audio = await delivery_router.try_deliver_cached(
                    chat_id=task.chat_id,
                    url_hash=job_url_hash,
                    format_signature="mp3_audio",
                    caption=audio_caption,
                    source_url=cache_source_url,
                )
                if cached_audio is None:
                    cached_audio = await delivery_router.try_deliver_cached(
                        chat_id=task.chat_id,
                        url_hash=job_url_hash,
                        format_signature="m4a_audio",
                        caption=audio_caption,
                        source_url=cache_source_url,
                    )
                if cached_audio is not None:
                    delivered_msg_ids.extend(cached_audio.delivered_message_ids)
            upload_ms = round((time.perf_counter() - t_cache_up) * 1000.0, 2)
            await _schedule_safety_autodelete()
            await record_daily_download(
                getattr(queue, "_redis", None),
                success=True,
                cache_hit=True,
                is_group=task.chat_id < 0,
            )
            if task.chat_id < 0 and group_repo is not None:
                with contextlib.suppress(Exception):
                    await group_repo.record_group_download(task.chat_id)
            await _purge_job_records()
            await _emit("Completed", title=item_title, percent=100.0, completed=True)
            exec_ms = round((time.perf_counter() - pipeline_started) * 1000.0, 2)
            rounded_db_ms = round(db_ms, 2)
            logger.info(
                "processing_pipeline_timings",
                request_id=req_id,
                job_id=task.job_id,
                via="cache",
                cache_hit=True,
                queue_wait_ms=queue_wait_ms,
                discovery_ms=task.discovery_ms,
                redirect_ms=redirect_ms,
                extract_ms=extract_ms,
                db_ms=rounded_db_ms,
                download_ms=0.0,
                mux_ms=0.0,
                upload_ms=upload_ms,
                telegram_upload_ms=upload_ms,
                exec_ms=exec_ms,
                external_wait_ms=round(redirect_ms + extract_ms + upload_ms, 2),
                total_ms=round(queue_wait_ms + exec_ms, 2),
            )
            return True

        # 1. Fast-path 2-tier cache hit (<1s, zero download)
        if await _try_deliver_cached_with_companion(selected_fmt):
            return

        # 1b. Viral URL single-flight deduplication: coalesce simultaneous identical downloads
        acquire_sf = getattr(queue, "acquire_singleflight_lock", None)
        locked_sf = getattr(queue, "is_singleflight_locked", None)

        async def _try_acquire_sf(url_hash: str, format_signature: str) -> bool:
            if not callable(acquire_sf):
                return False
            res = acquire_sf(
                url_hash=url_hash,
                format_signature=format_signature,
                owner_job_id=task.job_id,
                ttl_seconds=singleflight_lock_ttl_seconds,
            )
            if callable(getattr(res, "__await__", None)):
                return bool(await res)
            return False

        if callable(acquire_sf) and job_url_hash:
            acquired = await _try_acquire_sf(job_url_hash, selected_fmt.format_signature)
            if not acquired and singleflight_wait_seconds > 0:
                wait_deadline = time.monotonic() + singleflight_wait_seconds
                while time.monotonic() < wait_deadline:
                    if await queue.is_cancelled(task.job_id):
                        raise JobCancelledError()
                    if await _try_deliver_cached_with_companion(selected_fmt):
                        return
                    if callable(locked_sf):
                        lock_res = locked_sf(
                            url_hash=job_url_hash,
                            format_signature=selected_fmt.format_signature,
                        )
                        still_locked = (
                            bool(await lock_res)
                            if callable(getattr(lock_res, "__await__", None))
                            else False
                        )
                        if not still_locked:
                            break
                    await asyncio.sleep(0.5)
                if await _try_deliver_cached_with_companion(selected_fmt):
                    return
                acquired = await _try_acquire_sf(job_url_hash, selected_fmt.format_signature)
            if acquired:
                active_singleflight_key = (job_url_hash, selected_fmt.format_signature)

        # 2. Non-critical DB status write moved off critical path; direct_mode skips DB write
        if not task.direct_mode:
            fmt_id_for_status = selected_fmt.format_id

            async def _mark_processing_bg() -> None:
                with contextlib.suppress(Exception):
                    await job_repo.update_status(
                        job_id=job_uuid,
                        status="PROCESSING",
                        selected_format_id=fmt_id_for_status,
                    )

            _spawn_bg(_mark_processing_bg())

        if provider_id_hint:
            adapter = registry.get_by_id(provider_id_hint)
        elif hasattr(registry, "resolve"):
            adapter = registry.resolve(item_source_url)
        else:
            adapter = registry.get_by_id("ytdlp")

        async with JobWorkspace(temp_root, task.job_id) as ws:
            await _emit("Downloading", title=item_title, percent=0.0, detail="Downloading media...")

            async def _dl_progress(downloaded: int, total: int | None) -> None:
                if await queue.is_cancelled(task.job_id):
                    return
                pct = (downloaded / total * 100.0) if total and total > 0 else None
                detail = (
                    f"{downloaded / (1024 * 1024):.1f} MB downloaded"
                    if pct is None and downloaded > 0
                    else None
                )
                await _emit("Downloading", title=item_title, percent=pct, detail=detail)

            req = ProcessingRequest(
                job_id=task.job_id,
                provider_id=adapter.provider_id,
                source_url=item_source_url,
                selected_format=selected_fmt,
                output_kind=selected_fmt.output_kind,
                title=item_title,
                max_file_size_bytes=max_file_size_bytes,
            )

            async def _run_download_cancellable(
                dl_adapter: Any,
                dl_req: ProcessingRequest,
                meta_out: dict[str, Any] | None = None,
            ) -> Path:
                if meta_out is not None and isinstance(dl_adapter, (YtDlpAdapter, TeraboxProvider)):
                    coro = dl_adapter.download(
                        dl_req,
                        ws.path,
                        progress_cb=_dl_progress,
                        metadata_out=meta_out,
                    )
                else:
                    coro = dl_adapter.download(dl_req, ws.path, progress_cb=_dl_progress)
                dl_task = asyncio.create_task(coro)

                async def _watch_cancel() -> None:
                    while not dl_task.done():
                        await asyncio.sleep(0.5)
                        if await queue.is_cancelled(task.job_id):
                            raise JobCancelledError()

                watch_task = asyncio.create_task(_watch_cancel())
                try:
                    done, _pending = await asyncio.wait(
                        {dl_task, watch_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if watch_task in done:
                        watch_exc = watch_task.exception()
                        if watch_exc is not None:
                            dl_task.cancel()
                            with contextlib.suppress(asyncio.CancelledError, Exception):
                                await dl_task
                            raise watch_exc
                    return await dl_task
                finally:
                    watch_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await watch_task

            async def _download_and_mux(
                cur_adapter: Any,
                cur_req: ProcessingRequest,
                cur_fmt: MediaFormat,
            ) -> tuple[Path, ProcessedOutput, float, float]:
                nonlocal item_title, caption, audio_caption, selected_fmt
                dl_meta: dict[str, Any] = {}
                t_dl = time.perf_counter()
                cur_raw = await _run_download_cancellable(
                    cur_adapter,
                    cur_req,
                    meta_out=dl_meta if task.direct_mode else None,
                )
                dl_elapsed_ms = (time.perf_counter() - t_dl) * 1000.0
                if isinstance(dl_meta.get("selected_format"), MediaFormat):
                    dl_fmt = dl_meta["selected_format"]
                    cur_fmt = dl_fmt
                    selected_fmt = dl_fmt
                    cur_req = cur_req.model_copy(
                        update={"selected_format": dl_fmt, "output_kind": dl_fmt.output_kind}
                    )
                elif isinstance(dl_meta.get("output_kind"), OutputKind):
                    cur_kind = dl_meta["output_kind"]
                    cur_fmt = cur_fmt.model_copy(update={"output_kind": cur_kind})
                    selected_fmt = cur_fmt
                    cur_req = cur_req.model_copy(update={"output_kind": cur_kind})
                if dl_meta.get("title"):
                    item_title = str(dl_meta["title"])
                    cur_req = cur_req.model_copy(update={"title": item_title})
                    caption = build_delivery_caption(item_title, classification)
                    audio_caption = build_delivery_caption(
                        item_title,
                        classification,
                        is_companion_audio=True,
                    )
                if await queue.is_cancelled(task.job_id):
                    raise JobCancelledError()
                if cur_fmt.output_kind not in {
                    OutputKind.IMAGE,
                    OutputKind.ALBUM,
                    OutputKind.DOCUMENT,
                }:
                    await _emit("Remuxing", title=item_title)
                t_mux = time.perf_counter()
                cur_out = await processor.process(cur_req, cur_raw, ws)
                mux_elapsed_ms = (time.perf_counter() - t_mux) * 1000.0
                return cur_raw, cur_out, dl_elapsed_ms, mux_elapsed_ms

            download_ms = 0.0
            mux_ms = 0.0
            try:
                raw_path, processed, dl_ms_run, mux_ms_run = await _download_and_mux(
                    adapter, req, selected_fmt
                )
                download_ms += dl_ms_run
                mux_ms += mux_ms_run
            except MediaSaveoError as exc:
                if await queue.is_cancelled(task.job_id):
                    raise JobCancelledError() from exc
                recovered = False
                if exc.code in {ErrorCode.FORMAT_UNAVAILABLE, ErrorCode.SOURCE_UNAVAILABLE}:
                    fallback = select_fallback_format(selected_fmt, available_formats)
                    if fallback is not None:
                        selected_fmt = fallback
                        req = req.model_copy(update={"selected_format": fallback})
                        raw_path, processed, dl_ms_run, mux_ms_run = await _download_and_mux(
                            adapter, req, selected_fmt
                        )
                        download_ms += dl_ms_run
                        mux_ms += mux_ms_run
                        recovered = True
                is_yt_source = is_youtube_url(item_source_url) or is_youtube_url(normalized_url)
                allow_direct_fallback = (
                    not recovered
                    and task.direct_mode
                    and adapter.provider_id == "ytdlp"
                    and not is_yt_source
                    and (
                        exc.code
                        in {
                            ErrorCode.FORMAT_UNAVAILABLE,
                            ErrorCode.SOURCE_UNAVAILABLE,
                            ErrorCode.SOURCE_UNSUPPORTED,
                            ErrorCode.NO_MEDIA_FOUND,
                            ErrorCode.PROCESSING_FAILED,
                        }
                        or (
                            exc.code == ErrorCode.ACCESS_RESTRICTED
                            and (
                                is_pinterest_url(item_source_url)
                                or is_instagram_url(item_source_url)
                            )
                        )
                    )
                )
                if allow_direct_fallback:
                    disc_res = None
                    gallery_adapter = None
                    with contextlib.suppress(KeyError, Exception):
                        gallery_adapter = registry.get_by_id("gallery_dl")
                    if gallery_adapter is not None:
                        with contextlib.suppress(MediaSaveoError, Exception):
                            disc_res = await gallery_adapter.discover(item_source_url)
                    if disc_res is None or not disc_res.items:
                        with contextlib.suppress(MediaSaveoError, Exception):
                            disc_res = await discover_webpage_fallback(item_source_url)
                    if disc_res is not None and disc_res.items:
                        disc_item = disc_res.items[0]
                        auto_img = select_group_auto_format(
                            disc_item.formats,
                            prefer_audio=task.prefer_audio,
                        )
                        if auto_img is not None:
                            fallback_adapter: Any = gallery_adapter or adapter
                            if disc_res.provider_id == "direct_media":
                                with contextlib.suppress(KeyError, Exception):
                                    fallback_adapter = registry.get_by_id("direct_media")
                            adapter = fallback_adapter
                            selected_fmt = auto_img
                            item_title = disc_item.title
                            caption = build_delivery_caption(item_title, classification)
                            dl_target_url = auto_img.direct_url or disc_item.source_url
                            req = ProcessingRequest(
                                job_id=task.job_id,
                                provider_id=fallback_adapter.provider_id,
                                source_url=dl_target_url,
                                selected_format=selected_fmt,
                                output_kind=selected_fmt.output_kind,
                                title=item_title,
                                max_file_size_bytes=max_file_size_bytes,
                            )
                            try:
                                (
                                    raw_path,
                                    processed,
                                    dl_ms_run,
                                    mux_ms_run,
                                ) = await _download_and_mux(fallback_adapter, req, selected_fmt)
                                download_ms += dl_ms_run
                                mux_ms += mux_ms_run
                                recovered = True
                            except MediaSaveoError:
                                recovered = False
                if not recovered:
                    raise

            if await queue.is_cancelled(task.job_id):
                raise JobCancelledError()

            if not task.direct_mode:

                async def _mark_uploading_bg(sz: int) -> None:
                    with contextlib.suppress(Exception):
                        await job_repo.update_status(
                            job_id=job_uuid,
                            status="UPLOADING",
                            file_size_bytes=sz,
                        )

                _spawn_bg(_mark_uploading_bg(processed.file_size_bytes))

            if bot is not None and not task.inline_message_id:
                with contextlib.suppress(Exception):
                    action_kind = (
                        "upload_audio"
                        if processed.output_kind in {OutputKind.AUDIO_MP3, OutputKind.AUDIO_M4A}
                        else "upload_photo"
                        if processed.output_kind in {OutputKind.IMAGE, OutputKind.ALBUM}
                        else "upload_document"
                        if processed.output_kind == OutputKind.DOCUMENT
                        else "upload_video"
                    )
                    _spawn_bg(bot.send_chat_action(chat_id=task.chat_id, action=action_kind))
            await _emit("Uploading", title=item_title, percent=0.0)

            if task.inline_message_id:
                bot_api_limit = int(getattr(delivery_router, "_bot_api_max_bytes", 51_380_224))
                if processed.file_size_bytes > bot_api_limit:
                    await _purge_job_records()
                    await _emit(
                        "InlineTooLarge",
                        title=item_title,
                        detail=(
                            "This file exceeds the 50 MB Telegram Bot API inline limit. "
                            "Open the bot to download it directly."
                        ),
                        completed=True,
                        bot_api_too_large=True,
                    )
                    return

            post_reply_markup: InlineKeyboardMarkup | None = None
            redis_conn = getattr(queue, "_redis", None)
            if (
                task.direct_mode
                and not task.inline_message_id
                and adapter.provider_id != "terabox"
                and processed.output_kind == OutputKind.VIDEO_MP4
                and not selected_fmt.is_audio_only
                and redis_conn is not None
                and hasattr(redis_conn, "set")
            ):
                with contextlib.suppress(Exception):
                    post_reply_markup = await build_post_delivery_keyboard(
                        store=RedisCallbackStore(redis_conn),
                        user_id=task.user_id,
                        job_id=task.job_id,
                        source_url=normalized_url,
                        output_kind=processed.output_kind,
                        format_signature=selected_fmt.format_signature,
                    )

            async def _mtproto_progress(sent: int, total: int) -> None:
                pct = (sent / total * 100.0) if total > 0 else None
                await _emit("Uploading", title=item_title, percent=pct)

            t_upload = time.perf_counter()
            target_chat_id = (
                task.inline_dump_chat_id
                if task.inline_message_id and task.inline_dump_chat_id is not None
                else task.chat_id
            )
            deliver_kwargs: dict[str, Any] = {
                "chat_id": target_chat_id,
                "url_hash": job_url_hash or task.job_id,
                "format_signature": selected_fmt.format_signature,
                "output": processed,
                "caption": caption,
                "mtproto_progress_cb": _mtproto_progress,
                "source_url": cache_source_url,
            }
            if post_reply_markup is not None:
                deliver_kwargs["reply_markup"] = post_reply_markup
            delivery_res = await delivery_router.deliver_file(**deliver_kwargs)
            upload_ms = (time.perf_counter() - t_upload) * 1000.0
            delivered_msg_ids.extend(delivery_res.delivered_message_ids)

            # In legacy discovery-selected video jobs, deliver companion audio too.
            # In direct_mode, "🎵 Audio (MP3)" button below the video handles on-demand audio.
            if (
                not task.direct_mode
                and not task.inline_message_id
                and selected_fmt.output_kind == OutputKind.VIDEO_MP4
                and not selected_fmt.is_audio_only
            ):
                with contextlib.suppress(Exception):
                    detected_audio = processed.audio_codec
                    if detected_audio is None:
                        probe_audio = await processor.probe(raw_path)
                        detected_audio = probe_audio.audio_codec
                    if detected_audio:
                        use_m4a = detected_audio.lower() in {"aac", "alac"}
                        comp_kind = OutputKind.AUDIO_M4A if use_m4a else OutputKind.AUDIO_MP3
                        comp_sig = "m4a_audio" if use_m4a else "mp3_audio"
                        comp_ext = "m4a" if use_m4a else "mp3"
                        comp_label = "M4A Audio" if use_m4a else "MP3 Audio"
                        audio_fmt = MediaFormat(
                            format_id=selected_fmt.format_id,
                            format_signature=comp_sig,
                            label=comp_label,
                            ext=comp_ext,
                            output_kind=comp_kind,
                            is_audio_only=True,
                        )
                        audio_req = ProcessingRequest(
                            job_id=task.job_id,
                            provider_id=adapter.provider_id,
                            source_url=item_source_url,
                            selected_format=audio_fmt,
                            output_kind=comp_kind,
                            title=item_title,
                            artist=classification.source_name,
                            max_file_size_bytes=max_file_size_bytes,
                        )
                        t_comp_mux = time.perf_counter()
                        audio_out = await processor.process(audio_req, raw_path, ws)
                        mux_ms += (time.perf_counter() - t_comp_mux) * 1000.0
                        if await queue.is_cancelled(task.job_id):
                            raise JobCancelledError()
                        t_comp_up = time.perf_counter()
                        audio_res = await delivery_router.deliver_file(
                            chat_id=task.chat_id,
                            url_hash=job_url_hash or task.job_id,
                            format_signature=comp_sig,
                            output=audio_out,
                            caption=audio_caption,
                            source_url=cache_source_url,
                        )
                        upload_ms += (time.perf_counter() - t_comp_up) * 1000.0
                        delivered_msg_ids.extend(audio_res.delivered_message_ids)

        if not task.inline_message_id:
            await _schedule_safety_autodelete()
        redis_conn = getattr(queue, "_redis", None)
        await record_daily_download(
            redis_conn,
            success=True,
            cache_hit=used_cache_hit,
            is_group=bool(not task.inline_message_id and task.chat_id < 0),
        )
        if not used_cache_hit and processed.file_size_bytes > 0 and download_ms > 0:
            await record_transfer_speed(
                redis_conn,
                bytes_count=processed.file_size_bytes,
                duration_ms=download_ms,
            )
        if not task.inline_message_id and task.chat_id < 0 and group_repo is not None:
            with contextlib.suppress(Exception):
                await group_repo.record_group_download(task.chat_id)
        await _purge_job_records()
        await _emit(
            "Completed",
            title=item_title,
            percent=100.0,
            completed=True,
            telegram_file_id=delivery_res.telegram_file_id if task.inline_message_id else None,
            media_type=processed.output_kind.value if task.inline_message_id else None,
        )
        exec_ms = round((time.perf_counter() - pipeline_started) * 1000.0, 2)
        rounded_db_ms = round(db_ms, 2)
        rounded_dl_ms = round(download_ms, 2)
        rounded_mux_ms = round(mux_ms, 2)
        rounded_up_ms = round(upload_ms, 2)
        logger.info(
            "processing_pipeline_timings",
            request_id=req_id,
            job_id=task.job_id,
            via=delivery_res.via,
            cache_hit=used_cache_hit,
            direct_mode=task.direct_mode,
            queue_wait_ms=queue_wait_ms,
            discovery_ms=task.discovery_ms,
            redirect_ms=redirect_ms,
            extract_ms=extract_ms,
            db_ms=rounded_db_ms,
            download_ms=rounded_dl_ms,
            mux_ms=rounded_mux_ms,
            upload_ms=rounded_up_ms,
            telegram_upload_ms=rounded_up_ms,
            exec_ms=exec_ms,
            external_wait_ms=round(redirect_ms + extract_ms + rounded_dl_ms + rounded_up_ms, 2),
            total_ms=round(queue_wait_ms + exec_ms, 2),
            file_size_bytes=processed.file_size_bytes,
        )

    except JobCancelledError:
        with contextlib.suppress(Exception):
            upd_res = job_repo.update_status(job_id=job_uuid, status="CANCELLED")
            if inspect.isawaitable(upd_res):
                await upd_res
        reason = await queue.get_cancel_reason(task.job_id)
        if reason == "superseded":
            sup_msg = "Superseded by your newer link. Only the latest link runs."
            await _emit("Superseded", detail=sup_msg, completed=True)
        else:
            await _emit("Cancelled", detail="Cancelled at user request.", completed=True)
    except MediaSaveoError as exc:
        if exc.code == ErrorCode.JOB_TIMEOUT:
            with contextlib.suppress(Exception):
                upd_res = job_repo.update_status(
                    job_id=job_uuid,
                    status="TIMED_OUT",
                    error_code=exc.code.value,
                    error_message=str(exc),
                )
                if inspect.isawaitable(upd_res):
                    await upd_res
        await record_daily_download(
            getattr(queue, "_redis", None),
            success=False,
            cache_hit=False,
            is_group=task.chat_id < 0,
        )
        logger.warning(
            "processing_worker_mediasaveo_error",
            job_id=task.job_id,
            error_code=exc.code.value,
            error=str(exc),
        )
        final_stage = "Timed Out" if exc.code == ErrorCode.JOB_TIMEOUT else "Failed"
        await _emit(final_stage, detail=exc.user_message, completed=True)
    except Exception:
        await record_daily_download(
            getattr(queue, "_redis", None),
            success=False,
            cache_hit=False,
            is_group=task.chat_id < 0,
        )
        logger.exception("processing_worker_unhandled_error", job_id=task.job_id)
        safe_msg = get_user_safe_message(ErrorCode.PROCESSING_FAILED)
        await _emit("Failed", detail=safe_msg, completed=True)
    finally:
        if bg_tasks:
            with contextlib.suppress(Exception):
                await asyncio.gather(*list(bg_tasks), return_exceptions=True)
        if active_singleflight_key is not None and callable(release_sf):
            sf_url_hash, sf_fmt_sig = active_singleflight_key
            with contextlib.suppress(Exception):
                rel_res = release_sf(
                    url_hash=sf_url_hash,
                    format_signature=sf_fmt_sig,
                    owner_job_id=task.job_id,
                )
                if callable(getattr(rel_res, "__await__", None)):
                    await rel_res
        with contextlib.suppress(Exception):
            await queue.release_user_slot(user_id=task.user_id, job_id=task.job_id)
        await _purge_job_records()
        clear_request_context()


async def run_processing_worker(*, max_concurrent_jobs: int = 3) -> None:
    """Run the media processing worker loop with bounded concurrency."""
    settings = get_settings()
    configure_logging(log_level=settings.log_level, log_format=settings.log_format)
    log_cookies_startup_status(settings.operator_cookies_path, service_name="processing_worker")
    log_ytdlp_js_startup_status(
        service_name="processing_worker",
        has_po_token=bool(settings.operator_po_token),
        has_youtube_proxy=bool(settings.operator_youtube_proxy_url),
    )

    engine = await create_warm_engine_from_settings(settings)
    session_factory = create_session_factory(engine)
    job_repo = JobRepository(session_factory)
    group_repo = GroupRepository(session_factory)
    user_repo = UserRepository(session_factory)
    cache_repo = MediaCacheRepository(session_factory)
    compat_registry = CompatibilityRegistry.load_from_manifests()
    circuit_breaker = ProviderCircuitBreaker()
    redis_client = get_redis_client_from_settings(settings)
    set_redirect_cache_redis(redis_client)
    queue = RedisJobQueue(redis_client)

    bot = Bot(
        token=settings.bot_token.get_secret_value(),
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )

    mtproto: BotTokenMTProtoUploader | None = None
    api_hash_val = (
        settings.telegram_api_hash.get_secret_value() if settings.telegram_api_hash else None
    )
    bot_token_val = settings.bot_token.get_secret_value()
    if is_mtproto_configured(
        api_id=settings.telegram_api_id,
        api_hash=api_hash_val,
        bot_token=bot_token_val,
    ):
        assert settings.telegram_api_id is not None
        assert api_hash_val is not None
        mtproto = BotTokenMTProtoUploader(
            api_id=settings.telegram_api_id,
            api_hash=api_hash_val,
            bot_token=bot_token_val,
            session_name=settings.mtproto_session_name,
        )
    elif settings.telegram_api_id is not None or api_hash_val is not None:
        logger.warning(
            "mtproto_disabled_invalid_credentials",
            reason=validate_mtproto_credentials(
                api_id=settings.telegram_api_id,
                api_hash=api_hash_val,
                bot_token=bot_token_val,
            ),
        )

    media_cache = TwoTierMediaCache(
        redis_client=redis_client,
        repo=cache_repo,
        ttl_seconds=settings.media_cache_ttl_days * 86_400,
    )
    delivery_router = HybridDeliveryRouter(
        transport=AiogramDeliveryTransport(
            bot, upload_timeout_seconds=settings.bot_api_upload_timeout_seconds
        ),
        cache=media_cache,
        mtproto=mtproto,
        bot_api_max_bytes=settings.bot_api_max_bytes,
        max_file_size_bytes=settings.max_file_size_bytes,
        enable_cache_persistence=True,
    )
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
        ]
    )
    processor = FFmpegProcessor(timeout_seconds=settings.ffmpeg_timeout_seconds)

    effective_temp_root = resolve_fast_temp_root(
        settings.job_temp_root,
        use_tmpfs=settings.enable_tmpfs_workspace,
    )

    semaphore = asyncio.Semaphore(max(1, max_concurrent_jobs))
    in_flight: set[asyncio.Task[None]] = set()
    autodelete_tasks: set[asyncio.Task[None]] = set()
    worker_started_at = await queue.record_runtime_startup("processing")

    async def _run_bounded(queued_task: ProcessingTask) -> None:
        async with semaphore:
            await process_media_task(
                queued_task,
                job_repo=job_repo,
                queue=queue,
                registry=registry,
                processor=processor,
                delivery_router=delivery_router,
                temp_root=effective_temp_root,
                max_file_size_bytes=settings.max_file_size_bytes,
                cache_repo=cache_repo,
                group_repo=group_repo,
                user_repo=user_repo,
                compat_registry=compat_registry,
                circuit_breaker=circuit_breaker,
                bot=bot,
                autodelete_tasks=autodelete_tasks,
                worker_started_at=worker_started_at,
                stale_max_age_seconds=float(settings.stale_request_max_age_seconds),
                singleflight_lock_ttl_seconds=settings.singleflight_lock_ttl_seconds,
                singleflight_wait_seconds=settings.singleflight_wait_seconds,
            )

    def _log_task_done(done_task: asyncio.Task[None]) -> None:
        in_flight.discard(done_task)
        if done_task.cancelled():
            return
        exc = done_task.exception()
        if exc is not None:
            logger.error("processing_background_task_failed", error=str(exc))

    stop_event = asyncio.Event()
    install_shutdown_signals(stop_event)

    logger.info("processing_worker_started", max_concurrent_jobs=max_concurrent_jobs)
    try:
        while not stop_event.is_set():
            try:
                await queue.record_worker_heartbeat("processing")
                task = await queue.dequeue_processing(timeout_seconds=5)
                if task is not None and not stop_event.is_set():
                    bg = asyncio.create_task(_run_bounded(task))
                    in_flight.add(bg)
                    bg.add_done_callback(_log_task_done)
                elif task is not None:
                    await queue.enqueue_processing(task)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("processing_worker_loop_error")
                await asyncio.sleep(1.0)
    finally:
        if in_flight:
            with contextlib.suppress(Exception):
                await asyncio.wait(list(in_flight), timeout=15.0)
        for bg in list(in_flight):
            bg.cancel()
        if in_flight:
            with contextlib.suppress(Exception):
                await asyncio.gather(*in_flight, return_exceptions=True)
        for ad_task in list(autodelete_tasks):
            ad_task.cancel()
        if autodelete_tasks:
            with contextlib.suppress(Exception):
                await asyncio.gather(*autodelete_tasks, return_exceptions=True)
        if mtproto is not None:
            await mtproto.close()
        with contextlib.suppress(Exception):
            tb_prov = registry.get_by_id("terabox")
            aclose_fn = getattr(tb_prov, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()
        await bot.session.close()
        await close_shared_http_client()
        await close_redis_client()
        await engine.dispose()
        logger.info("processing_worker_stopped")


if __name__ == "__main__":
    asyncio.run(run_processing_worker())
