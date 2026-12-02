"""Application entrypoint for the Media Saveo Telegram Bot."""

import asyncio
import contextlib
from html import escape

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.types import (
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web
from redis.asyncio import Redis

from bot.dispatcher import create_dispatcher
from bot.handlers.inline import build_inline_fallback_markup
from bot.services.bot_identity import resolve_bot_username
from bot.services.force_join import ForceJoinService
from bot.services.orchestrator import OrchestratorJobService
from bot.ui.messages import build_error_card
from bot.ui.stickers import send_optional_sticker
from core.cache.media_cache import TwoTierMediaCache
from core.config import Settings, get_settings
from core.contracts.media import OutputKind
from core.logging import configure_logging, get_logger
from core.providers.compatibility_registry import CompatibilityRegistry
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.registry import ProviderRegistry
from core.providers.terabox_provider import TeraboxProvider
from core.providers.webpage_fallback import close_shared_http_client, set_redirect_cache_redis
from core.providers.ytdlp_adapter import YtDlpAdapter, log_ytdlp_js_startup_status
from core.queue.circuit_breaker import ProviderCircuitBreaker
from core.queue.job_queue import (
    PROGRESS_CHANNEL,
    ProgressEvent,
    RedisJobQueue,
)
from core.queue.redis_client import close_redis_client, get_redis_client_from_settings
from core.runtime import install_shutdown_signals
from core.security.cookies import log_cookies_startup_status
from database.repositories.admin_repo import AdminRepository
from database.repositories.cache_repo import MediaCacheRepository
from database.repositories.group_repo import GroupRepository
from database.repositories.job_repo import JobRepository
from database.repositories.referral_repo import ReferralRepository
from database.repositories.user_repo import UserRepository
from database.session import create_session_factory, create_warm_engine_from_settings


async def _finalize_inline_event(
    *,
    bot: Bot,
    event: ProgressEvent,
    bot_username: str | None,
) -> None:
    if not event.inline_message_id:
        return
    fallback_markup = build_inline_fallback_markup(bot_username)
    caption = f"<b>{escape(event.title[:200])}</b>" if event.title else None
    if event.stage == "Completed" and event.telegram_file_id:
        media: InputMediaVideo | InputMediaPhoto | InputMediaAudio | InputMediaDocument
        if event.media_type == OutputKind.IMAGE.value:
            media = InputMediaPhoto(media=event.telegram_file_id, caption=caption)
        elif event.media_type in {OutputKind.AUDIO_MP3.value, OutputKind.AUDIO_M4A.value}:
            media = InputMediaAudio(media=event.telegram_file_id, caption=caption)
        elif event.media_type == OutputKind.DOCUMENT.value:
            media = InputMediaDocument(media=event.telegram_file_id, caption=caption)
        else:
            media = InputMediaVideo(
                media=event.telegram_file_id,
                caption=caption,
                supports_streaming=True,
            )
        try:
            await bot.edit_message_media(
                inline_message_id=event.inline_message_id,
                media=media,
                reply_markup=None,
            )
            return
        except (TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter):
            pass

    if event.bot_api_too_large or event.stage == "InlineTooLarge":
        fallback_text = (
            "📦 <b>File Larger Than 50 MB</b>\n"
            "<blockquote>Telegram inline messages only support files up to 50 MB. "
            "Tap below to download it directly in chat.</blockquote>"
        )
    else:
        fallback_text = build_error_card(
            event.detail or "Could not deliver this media inline. Tap below to try in DM."
        )

    with contextlib.suppress(TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter):
        await bot.edit_message_text(
            inline_message_id=event.inline_message_id,
            text=fallback_text,
            reply_markup=fallback_markup,
        )


async def _progress_listener(
    *,
    bot: Bot,
    redis_client: Redis,
    min_interval_seconds: float = 3.0,
    success_sticker_id: str | None = None,
    bot_username: str | None = None,
) -> None:
    """Subscribe to worker ProgressEvents and finalize status messages on completion/failure."""
    _ = min_interval_seconds
    logger = get_logger("bot.progress_listener")
    while True:
        pubsub = redis_client.pubsub()
        try:
            await pubsub.subscribe(PROGRESS_CHANNEL)
            async for message in pubsub.listen():
                if message.get("type") != "message":
                    continue
                event = ProgressEvent.model_validate_json(str(message["data"]))
                if not event.completed:
                    # Keep the static "Please wait" message untouched (no intermediate edits).
                    continue
                if event.inline_message_id:
                    await _finalize_inline_event(
                        bot=bot,
                        event=event,
                        bot_username=bot_username,
                    )
                    continue
                if event.stage == "Completed":
                    with contextlib.suppress(
                        TelegramBadRequest,
                        TelegramNetworkError,
                        TelegramRetryAfter,
                    ):
                        await bot.delete_message(
                            chat_id=event.chat_id,
                            message_id=event.message_id,
                        )
                    await send_optional_sticker(
                        bot,
                        chat_id=event.chat_id,
                        sticker_id=success_sticker_id,
                    )
                elif event.stage == "Superseded" and event.detail:
                    with contextlib.suppress(
                        TelegramBadRequest,
                        TelegramNetworkError,
                        TelegramRetryAfter,
                    ):
                        await bot.edit_message_text(
                            chat_id=event.chat_id,
                            message_id=event.message_id,
                            text=(
                                "🔄 <b>Replaced by Newer Link</b>\n\n"
                                f"<blockquote>{escape(event.detail)}</blockquote>"
                            ),
                        )
                elif event.stage in {"Failed", "Cancelled", "Timed Out"}:
                    fallback_detail = (
                        "This job was cancelled."
                        if event.stage == "Cancelled"
                        else "This download timed out. Please try again."
                        if event.stage == "Timed Out"
                        else "Something went wrong while processing this link."
                    )
                    with contextlib.suppress(
                        TelegramBadRequest,
                        TelegramNetworkError,
                        TelegramRetryAfter,
                    ):
                        await bot.edit_message_text(
                            chat_id=event.chat_id,
                            message_id=event.message_id,
                            text=build_error_card(event.detail or fallback_detail),
                        )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("progress_listener_error_reconnecting")
            await asyncio.sleep(1.0)
        finally:
            with contextlib.suppress(Exception):
                await pubsub.unsubscribe(PROGRESS_CHANNEL)
            with contextlib.suppress(Exception):
                await pubsub.aclose()  # type: ignore[no-untyped-call]


def build_webhook_app(
    *,
    bot: Bot,
    dp: Dispatcher,
    settings: Settings,
) -> web.Application:
    """Create an aiohttp web application exposing /healthz and the Telegram webhook route."""
    app = web.Application()

    async def _healthz(_request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "mode": "webhook"})

    app.router.add_get("/healthz", _healthz)
    secret = settings.webhook_secret.get_secret_value() if settings.webhook_secret else None
    webhook_requests_handler = SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
        secret_token=secret,
    )
    webhook_requests_handler.register(app, path=settings.webhook_path)
    setup_application(app, dp, bot=bot)
    return app


async def _run_webhook(
    *,
    bot: Bot,
    dp: Dispatcher,
    settings: Settings,
    stop_event: asyncio.Event,
) -> None:
    """Serve Telegram webhook updates via aiohttp until stop_event is signaled."""
    if not settings.webhook_url:
        raise ValueError("WEBHOOK_URL must be set when BOT_MODE=webhook.")

    app = build_webhook_app(bot=bot, dp=dp, settings=settings)
    secret = settings.webhook_secret.get_secret_value() if settings.webhook_secret else None
    await bot.set_webhook(
        url=settings.webhook_url,
        secret_token=secret,
        allowed_updates=dp.resolve_used_update_types(),
        drop_pending_updates=False,
    )

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host=settings.webhook_host, port=settings.webhook_port)
    await site.start()
    try:
        await stop_event.wait()
    finally:
        await runner.cleanup()


async def run_bot() -> None:
    """Initialize config, logging, DB, Redis, orchestrator, and start polling or webhook."""
    settings = get_settings()
    configure_logging(log_level=settings.log_level, log_format=settings.log_format)
    log_cookies_startup_status(settings.operator_cookies_path, service_name="bot")
    log_ytdlp_js_startup_status(
        service_name="bot",
        has_po_token=bool(settings.operator_po_token),
        has_youtube_proxy=bool(settings.operator_youtube_proxy_url),
    )
    logger = get_logger("bot.main")

    engine = await create_warm_engine_from_settings(settings)
    session_factory = create_session_factory(engine)
    user_repo = UserRepository(session_factory)
    group_repo = GroupRepository(session_factory)
    referral_repo = ReferralRepository(session_factory)
    job_repo = JobRepository(session_factory)
    admin_repo = AdminRepository(session_factory)
    cache_repo = MediaCacheRepository(session_factory)

    redis_client = get_redis_client_from_settings(settings)
    set_redirect_cache_redis(redis_client)
    queue = RedisJobQueue(redis_client)
    bot_started_at = await queue.record_runtime_startup("bot")
    media_cache = TwoTierMediaCache(
        redis_client=redis_client,
        repo=cache_repo,
        ttl_seconds=settings.media_cache_ttl_days * 86_400,
    )
    compat_registry = CompatibilityRegistry.load_from_manifests()
    circuit_breaker = ProviderCircuitBreaker()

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
    job_service = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        max_concurrent_jobs_per_user=settings.max_concurrent_jobs_per_user,
        max_queue_depth=settings.max_queue_depth,
        rate_limit_requests=settings.user_rate_limit_requests,
        rate_limit_window_seconds=settings.user_rate_limit_window_seconds,
        discovery_cache_ttl_seconds=settings.discovery_cache_ttl_seconds,
        enable_discovery_cache=True,
        allow_non_standard_ports=settings.allow_non_standard_ports,
        compat_registry=compat_registry,
        circuit_breaker=circuit_breaker,
    )

    force_join_service = ForceJoinService(
        channel_id=settings.force_join_channel_id,
        channel_url=settings.force_join_channel_url,
        redis_client=redis_client,
    )

    bot = Bot(
        token=settings.bot_token.get_secret_value(),
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    bot_username = await resolve_bot_username(bot)
    dp = create_dispatcher(
        redis_client=redis_client,
        job_service=job_service,
        admin_user_ids=settings.admin_user_ids,
        admin_repo=admin_repo,
        user_repo=user_repo,
        group_repo=group_repo,
        referral_repo=referral_repo,
        circuit_breaker=circuit_breaker,
        compat_registry=compat_registry,
        media_cache=media_cache,
        force_join_service=force_join_service,
        settings=settings,
        bot_started_at=bot_started_at,
        bot_username=bot_username,
    )
    listener_task = asyncio.create_task(
        _progress_listener(
            bot=bot,
            redis_client=redis_client,
            min_interval_seconds=settings.progress_edit_interval_seconds,
            success_sticker_id=settings.sticker_success_id,
            bot_username=bot_username,
        )
    )

    stop_event = asyncio.Event()
    install_shutdown_signals(stop_event)

    logger.info("starting_bot", mode=settings.bot_mode)
    try:
        if settings.bot_mode == "webhook":
            await _run_webhook(bot=bot, dp=dp, settings=settings, stop_event=stop_event)
        else:
            with contextlib.suppress(TelegramBadRequest, TelegramNetworkError):
                await bot.delete_webhook(drop_pending_updates=False)
            await dp.start_polling(bot)
    finally:
        listener_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await listener_task
        await bot.session.close()
        await close_shared_http_client()
        await close_redis_client()
        await engine.dispose()
        logger.info("bot_stopped")


def main() -> None:
    """CLI entrypoint."""
    asyncio.run(run_bot())


if __name__ == "__main__":
    main()
