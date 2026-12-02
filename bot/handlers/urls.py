"""URL intake handlers (normal messages, captions, /dl, /audio)."""

import asyncio
import contextlib
import inspect
import re

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import InlineKeyboardMarkup, LinkPreviewOptions, Message
from redis.asyncio import Redis

from bot.keyboards.media import (
    build_cancel_keyboard,
    build_format_keyboard,
    build_multi_item_keyboard,
)
from bot.middlewares.maintenance import is_bot_paused
from bot.services.callback_store import CallbackStore
from bot.services.job_facade import BotJobService
from bot.services.telegram_retry import send_with_flood_guard
from bot.ui.messages import (
    build_error_card,
    build_multi_item_page_card,
    build_single_item_card,
)
from bot.ui.progress import ProgressStage, format_progress_text
from core.config import Settings
from core.contracts.media import DiscoveryCountKind
from core.errors.taxonomy import ErrorCode, MediaSaveoError, get_user_safe_message
from core.logging import bind_request_context, clear_request_context, generate_request_id
from core.metrics import record_daily_activity
from core.providers.format_normalizer import select_group_auto_format
from core.queue.job_queue import (
    CANCEL_MARKUP_KEY_PREFIX,
    DEFAULT_STALE_MAX_AGE_SECONDS,
    is_request_stale,
)
from database.repositories.group_repo import GroupRepository

router = Router(name="urls")

_URL_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
_ANY_SCHEME_RE = re.compile(r"\b[a-zA-Z][a-zA-Z0-9+.-]*://[^\s]+")
_BG_UI_TASKS: set[asyncio.Task[object]] = set()


def _fire_bg_ui(coro: object) -> None:
    """Launch non-critical UI calls (sendChatAction, non-blocking keyboard edits) off hot path."""
    if not inspect.iscoroutine(coro):
        return
    task: asyncio.Task[object] = asyncio.create_task(coro)
    _BG_UI_TASKS.add(task)
    task.add_done_callback(_BG_UI_TASKS.discard)


def extract_http_url(text: str | None) -> str | None:
    """Return the first HTTP/HTTPS URL from text, or None."""
    if not text:
        return None
    match = _URL_RE.search(text)
    if not match:
        return None
    return match.group(0).rstrip(".,);]")


async def _safe_edit_status(
    status_msg: Message,
    text: str,
    *,
    reply_markup: InlineKeyboardMarkup | None = None,
    link_preview_options: LinkPreviewOptions | None = None,
) -> None:
    """Edit URL status message safely across TelegramBadRequest, RetryAfter, and network blips."""
    with contextlib.suppress(TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter):
        if link_preview_options is not None:
            await status_msg.edit_text(
                text,
                reply_markup=reply_markup,
                link_preview_options=link_preview_options,
            )
        elif reply_markup is not None:
            await status_msg.edit_text(text, reply_markup=reply_markup)
        else:
            await status_msg.edit_text(text)


async def _process_url_intake(
    message: Message,
    *,
    raw_text: str | None,
    prefer_audio: bool,
    job_service: BotJobService | None,
    callback_store: CallbackStore | None,
    redis_client: Redis | None = None,
    bot_started_at: float | None = None,
    settings: Settings | None = None,
    group_repo: GroupRepository | None = None,
) -> None:
    bind_request_context(request_id=generate_request_id())
    try:
        await _process_url_intake_impl(
            message,
            raw_text=raw_text,
            prefer_audio=prefer_audio,
            job_service=job_service,
            callback_store=callback_store,
            redis_client=redis_client,
            bot_started_at=bot_started_at,
            settings=settings,
            group_repo=group_repo,
        )
    finally:
        clear_request_context()


async def _process_url_intake_impl(
    message: Message,
    *,
    raw_text: str | None,
    prefer_audio: bool,
    job_service: BotJobService | None,
    callback_store: CallbackStore | None,
    redis_client: Redis | None = None,
    bot_started_at: float | None = None,
    settings: Settings | None = None,
    group_repo: GroupRepository | None = None,
) -> None:
    if message.from_user is None:
        return

    is_group = str(getattr(message.chat, "type", "")).lower() in {"group", "supergroup"}

    max_age = (
        float(settings.stale_request_max_age_seconds)
        if settings is not None
        else DEFAULT_STALE_MAX_AGE_SECONDS
    )
    if is_request_stale(
        getattr(message, "date", None),
        started_at=bot_started_at,
        max_age_seconds=max_age,
    ):
        await message.answer(
            build_error_card(
                "This request expired while the bot was offline or restarting. "
                "Please send the link again now."
            )
        )
        return

    if await is_bot_paused(redis_client):
        await message.answer(
            build_error_card(
                "The bot is temporarily paused for maintenance. Please try again soon."
            )
        )
        return

    url = extract_http_url(raw_text)
    if url is None:
        if raw_text and _ANY_SCHEME_RE.search(raw_text):
            await message.answer(
                build_error_card(get_user_safe_message(ErrorCode.INVALID_URL)),
            )
        else:
            await message.answer(
                build_error_card(
                    "Please include a valid public <code>http://</code> "
                    "or <code>https://</code> link."
                ),
            )
        return

    if job_service is None or callback_store is None:
        await message.answer(
            build_error_card("Extraction workers are initializing. Please try again shortly."),
        )
        return

    _fire_bg_ui(
        record_daily_activity(
            redis_client,
            user_id=message.from_user.id,
            chat_id=message.chat.id,
            is_group=is_group,
        )
    )
    if is_group and group_repo is not None:

        async def _safe_group_upsert() -> None:
            with contextlib.suppress(Exception):
                res = group_repo.upsert_group(
                    message.chat.id,
                    title=getattr(message.chat, "title", None),
                    chat_type=str(getattr(message.chat, "type", "supergroup")).lower(),
                    username=getattr(message.chat, "username", None),
                    is_active=True,
                    increment_interaction=True,
                )
                if inspect.isawaitable(res):
                    await res

        _fire_bg_ui(_safe_group_upsert())

    preflight_consumed = False
    preflight_fn = getattr(job_service, "preflight_intake", None)
    if callable(preflight_fn):
        try:
            preflight_res = preflight_fn(
                user_id=message.from_user.id,
                url=url,
                check_rate_limit=True,
            )
            if inspect.isawaitable(preflight_res):
                await preflight_res
            preflight_consumed = True
        except MediaSaveoError as exc:
            err_msg = exc.user_message
            await send_with_flood_guard(
                lambda: message.answer(build_error_card(err_msg)),
                scope="url_error",
                chat_id=message.chat.id,
                max_wait_seconds=3.0,
                retry_once=False,
            )
            return
        except Exception:
            await send_with_flood_guard(
                lambda: message.answer(
                    build_error_card(get_user_safe_message(ErrorCode.PROCESSING_FAILED))
                ),
                scope="url_error",
                chat_id=message.chat.id,
                max_wait_seconds=3.0,
                retry_once=False,
            )
            return

    bot_obj = getattr(message, "bot", None)
    if bot_obj is not None:
        with contextlib.suppress(Exception):
            action_kind = "upload_audio" if prefer_audio else "upload_video"
            _fire_bg_ui(bot_obj.send_chat_action(chat_id=message.chat.id, action=action_kind))

    direct_enabled = getattr(job_service, "supports_direct_download", False) is True
    enqueue_direct = getattr(job_service, "enqueue_direct_download", None)
    if direct_enabled and callable(enqueue_direct):
        status_msg = await send_with_flood_guard(
            lambda: message.answer(
                format_progress_text(
                    stage=ProgressStage.DOWNLOADING,
                    detail="Starting fast download...",
                    percent=0.0,
                ),
            ),
            scope="url_status",
            chat_id=message.chat.id,
            max_wait_seconds=5.0,
            retry_once=True,
        )
        if status_msg is None:
            return
        try:
            direct_kwargs: dict[str, object] = {
                "user_id": message.from_user.id,
                "chat_id": message.chat.id,
                "status_message_id": status_msg.message_id,
                "url": url,
                "prefer_audio": prefer_audio,
            }
            if preflight_consumed:
                with contextlib.suppress(ValueError, TypeError):
                    if "skip_rate_limit" in inspect.signature(enqueue_direct).parameters:
                        direct_kwargs["skip_rate_limit"] = True
            job_id_res = enqueue_direct(**direct_kwargs)
            job_id = await job_id_res if inspect.isawaitable(job_id_res) else str(job_id_res)
        except MediaSaveoError as exc:
            await _safe_edit_status(status_msg, build_error_card(exc.user_message))
            return
        except Exception:
            await _safe_edit_status(
                status_msg,
                build_error_card(get_user_safe_message(ErrorCode.PROCESSING_FAILED)),
            )
            return

        uid = message.from_user.id
        target_status_msg = status_msg

        async def _attach_cancel_btn() -> None:
            wait_kb = await build_cancel_keyboard(
                store=callback_store,
                user_id=uid,
                job_id=job_id,
            )
            if redis_client is not None:
                cancel_btn = wait_kb.inline_keyboard[0][0]
                if cancel_btn.callback_data:
                    with contextlib.suppress(Exception):
                        await redis_client.set(
                            f"{CANCEL_MARKUP_KEY_PREFIX}{job_id}",
                            cancel_btn.callback_data,
                            ex=3600,
                        )
            edit_markup = getattr(target_status_msg, "edit_reply_markup", None)
            if callable(edit_markup):
                with contextlib.suppress(
                    TelegramBadRequest,
                    TelegramNetworkError,
                    TelegramRetryAfter,
                ):
                    res = edit_markup(reply_markup=wait_kb)
                    if inspect.isawaitable(res):
                        await res
                        return
            await _safe_edit_status(
                target_status_msg,
                format_progress_text(
                    stage=ProgressStage.DOWNLOADING,
                    detail="Downloading media...",
                    percent=0.0,
                ),
                reply_markup=wait_kb,
            )

        _fire_bg_ui(_attach_cancel_btn())
        return

    supersede_fn = getattr(job_service, "supersede_user_jobs", None)
    if callable(supersede_fn):
        sup_res = supersede_fn(user_id=message.from_user.id)
        if inspect.isawaitable(sup_res):
            await sup_res

    status_msg = await send_with_flood_guard(
        lambda: message.answer(
            format_progress_text(
                stage=ProgressStage.DISCOVERING,
                detail=None if is_group else "Inspecting media link...",
            ),
        ),
        scope="url_status",
        chat_id=message.chat.id,
        max_wait_seconds=5.0,
        retry_once=True,
    )
    if status_msg is None:
        return

    try:
        disc_kwargs: dict[str, object] = {
            "user_id": message.from_user.id,
            "chat_id": message.chat.id,
            "url": url,
            "prefer_audio": prefer_audio,
        }
        if preflight_consumed:
            with contextlib.suppress(ValueError, TypeError):
                if "skip_rate_limit" in inspect.signature(job_service.start_discovery).parameters:
                    disc_kwargs["skip_rate_limit"] = True
        job_id, discovery = await job_service.start_discovery(**disc_kwargs)  # type: ignore[arg-type]
    except MediaSaveoError as exc:
        await _safe_edit_status(status_msg, build_error_card(exc.user_message))
        return
    except Exception:
        await _safe_edit_status(
            status_msg,
            build_error_card(get_user_safe_message(ErrorCode.PROCESSING_FAILED)),
        )
        return

    if discovery.count_kind == DiscoveryCountKind.ZERO or not discovery.items:
        await _safe_edit_status(
            status_msg,
            build_error_card(get_user_safe_message(ErrorCode.NO_MEDIA_FOUND)),
        )
        return

    # Group / supergroup flow: skip quality/multi-item prompts, target <=720p directly.
    if is_group:
        item = discovery.items[0]
        auto_fmt = select_group_auto_format(
            item.formats,
            prefer_audio=prefer_audio,
            target_height=720,
        )
        format_sig = auto_fmt.format_signature if auto_fmt is not None else "mp4_720p"
        await _safe_edit_status(
            status_msg,
            format_progress_text(
                stage=ProgressStage.DOWNLOADING,
                title=item.title,
                percent=0.0,
            ),
        )
        try:
            await job_service.enqueue_processing(
                user_id=message.from_user.id,
                chat_id=message.chat.id,
                status_message_id=status_msg.message_id,
                job_id=job_id,
                item_index=item.item_index,
                format_signature=format_sig,
            )
        except MediaSaveoError as exc:
            await _safe_edit_status(status_msg, build_error_card(exc.user_message))
        except Exception:
            await _safe_edit_status(
                status_msg,
                build_error_card(get_user_safe_message(ErrorCode.PROCESSING_FAILED)),
            )
        return

    if discovery.count_kind == DiscoveryCountKind.SINGLE:
        item = discovery.items[0]
        if prefer_audio:
            audio_fmt = next(
                (f for f in item.formats if f.format_signature == "mp3_audio"),
                next((f for f in item.formats if f.is_audio_only), None),
            )
            if audio_fmt is not None:
                wait_text = format_progress_text(
                    stage=ProgressStage.DOWNLOADING,
                    title=item.title,
                    percent=0.0,
                )
                wait_kb = await build_cancel_keyboard(
                    store=callback_store,
                    user_id=message.from_user.id,
                    job_id=job_id,
                )
                await _safe_edit_status(
                    status_msg,
                    wait_text,
                    reply_markup=wait_kb,
                )
                try:
                    await job_service.enqueue_processing(
                        user_id=message.from_user.id,
                        chat_id=message.chat.id,
                        status_message_id=status_msg.message_id,
                        job_id=job_id,
                        item_index=item.item_index,
                        format_signature=audio_fmt.format_signature,
                    )
                except MediaSaveoError as exc:
                    await _safe_edit_status(status_msg, build_error_card(exc.user_message))
                return

        fmt_kb = await build_format_keyboard(
            store=callback_store,
            user_id=message.from_user.id,
            job_id=job_id,
            item=item,
            show_back=False,
        )
        preview = (
            LinkPreviewOptions(url=item.thumbnail_url, show_above_text=True)
            if item.thumbnail_url
            else LinkPreviewOptions(is_disabled=True)
        )
        await _safe_edit_status(
            status_msg,
            build_single_item_card(item, discovery.provider_id),
            reply_markup=fmt_kb,
            link_preview_options=preview,
        )
        return

    # Multi-video / playlist: never auto-pick; render paginated selection.
    multi_kb = await build_multi_item_keyboard(
        store=callback_store,
        user_id=message.from_user.id,
        job_id=job_id,
        items=discovery.items,
        page=0,
    )
    await _safe_edit_status(
        status_msg,
        build_multi_item_page_card(discovery, page=0),
        reply_markup=multi_kb,
    )


@router.message(Command("dl"))
async def handle_dl_command(
    message: Message,
    job_service: BotJobService | None = None,
    callback_store: CallbackStore | None = None,
    redis_client: Redis | None = None,
    bot_started_at: float | None = None,
    settings: Settings | None = None,
    group_repo: GroupRepository | None = None,
) -> None:
    """Handle /dl <url> command."""
    await _process_url_intake(
        message,
        raw_text=message.text,
        prefer_audio=False,
        job_service=job_service,
        callback_store=callback_store,
        redis_client=redis_client,
        bot_started_at=bot_started_at,
        settings=settings,
        group_repo=group_repo,
    )


@router.message(Command("audio"))
async def handle_audio_command(
    message: Message,
    job_service: BotJobService | None = None,
    callback_store: CallbackStore | None = None,
    redis_client: Redis | None = None,
    bot_started_at: float | None = None,
    settings: Settings | None = None,
    group_repo: GroupRepository | None = None,
) -> None:
    """Handle /audio <url> command for quick audio extraction."""
    await _process_url_intake(
        message,
        raw_text=message.text,
        prefer_audio=True,
        job_service=job_service,
        callback_store=callback_store,
        redis_client=redis_client,
        bot_started_at=bot_started_at,
        settings=settings,
        group_repo=group_repo,
    )


@router.message(F.text.contains("://") | F.caption.contains("://"))
async def handle_url_message(
    message: Message,
    job_service: BotJobService | None = None,
    callback_store: CallbackStore | None = None,
    redis_client: Redis | None = None,
    bot_started_at: float | None = None,
    settings: Settings | None = None,
    group_repo: GroupRepository | None = None,
) -> None:
    """Detect URLs sent directly in chat messages or media captions."""
    raw = message.text or message.caption
    await _process_url_intake(
        message,
        raw_text=raw,
        prefer_audio=False,
        job_service=job_service,
        callback_store=callback_store,
        redis_client=redis_client,
        bot_started_at=bot_started_at,
        settings=settings,
        group_repo=group_repo,
    )
