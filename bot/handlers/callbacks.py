"""Inline callback handlers with ownership validation, tap deduplication, and stale protection."""

import asyncio
import contextlib
import inspect
from collections.abc import Coroutine
from typing import Any

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, LinkPreviewOptions, Message
from redis.asyncio import Redis

from bot.keyboards.media import (
    build_cancel_keyboard,
    build_format_keyboard,
    build_multi_item_keyboard,
)
from bot.services.callback_store import CallbackPayload, CallbackStore, parse_callback_token
from bot.services.job_facade import BotJobService
from bot.ui.messages import (
    build_error_card,
    build_multi_item_page_card,
    build_single_item_card,
)
from bot.ui.progress import ProgressStage, format_progress_text
from core.errors.taxonomy import MediaSaveoError
from core.logging import bind_request_context, clear_request_context
from core.queue.job_queue import CANCEL_MARKUP_KEY_PREFIX

router = Router(name="callbacks")
_BG_CB_TASKS: set[asyncio.Task[Any]] = set()


def _fire_bg_cb(coro: Coroutine[Any, Any, Any]) -> None:
    """Execute non-critical callback acknowledgement / chat action in background."""
    task: asyncio.Task[Any] = asyncio.create_task(coro)
    _BG_CB_TASKS.add(task)
    task.add_done_callback(_BG_CB_TASKS.discard)


async def _safe_answer_callback(
    callback: CallbackQuery,
    text: str | None = None,
    *,
    show_alert: bool = False,
) -> None:
    """Answer a callback query safely, ignoring expired query IDs and network hiccups."""
    with contextlib.suppress(TelegramBadRequest, TelegramNetworkError):
        if text is None and not show_alert:
            await callback.answer()
        else:
            await callback.answer(text, show_alert=show_alert)


async def _safe_edit_callback_message(
    message: Message,
    text: str,
    *,
    reply_markup: InlineKeyboardMarkup | None = None,
    link_preview_options: LinkPreviewOptions | None = None,
) -> None:
    """Edit callback status message safely, ignoring no-op edits and network hiccups."""
    with contextlib.suppress(TelegramBadRequest, TelegramNetworkError):
        if link_preview_options is not None:
            await message.edit_text(
                text,
                reply_markup=reply_markup,
                link_preview_options=link_preview_options,
            )
        elif reply_markup is not None:
            await message.edit_text(text, reply_markup=reply_markup)
        else:
            await message.edit_text(text)


@router.callback_query(F.data.startswith("cb:"))
async def handle_media_callback(
    callback: CallbackQuery,
    callback_store: CallbackStore | None = None,
    job_service: BotJobService | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Handle paginated selection, format choice, back navigation, and cancellation."""
    if not isinstance(callback.message, Message):
        await _safe_answer_callback(callback, "This menu is no longer available.", show_alert=False)
        return

    token = parse_callback_token(callback.data)
    if token is None or callback_store is None or job_service is None:
        await _safe_answer_callback(
            callback,
            "This menu has expired. Please send the link again.",
            show_alert=False,
        )
        return

    payload = await callback_store.get_payload(token)
    if payload is None:
        await _safe_answer_callback(
            callback,
            "This menu has expired. Please send the link again.",
            show_alert=False,
        )
        return

    if callback.from_user.id != payload.user_id:
        await _safe_answer_callback(
            callback,
            "Only the user who started this request can use these buttons.",
            show_alert=True,
        )
        return

    acquired = await callback_store.acquire_tap_lock(token)
    if not acquired:
        await _safe_answer_callback(callback)
        return

    bind_request_context(
        request_id=payload.request_id or payload.job_id,
        job_id=payload.job_id,
    )
    try:
        await _dispatch_callback_payload(
            callback=callback,
            message=callback.message,
            payload=payload,
            callback_store=callback_store,
            job_service=job_service,
            redis_client=redis_client,
        )
    finally:
        clear_request_context()


async def _dispatch_callback_payload(
    *,
    callback: CallbackQuery,
    message: Message,
    payload: CallbackPayload,
    callback_store: CallbackStore,
    job_service: BotJobService,
    redis_client: Redis | None = None,
) -> None:
    if payload.action == "noop":
        _fire_bg_cb(_safe_answer_callback(callback))
        return

    if payload.action == "cancel":
        _fire_bg_cb(_safe_answer_callback(callback, "Cancelled"))
        await job_service.cancel_job(user_id=payload.user_id, job_id=payload.job_id)
        await _safe_edit_callback_message(
            message,
            "<b>Cancelled</b>\n\n<blockquote>This job was cancelled at your request.</blockquote>",
        )
        return

    if payload.action == "alt":
        _fire_bg_cb(_safe_answer_callback(callback, "Starting download..."))
        source_url = getattr(payload, "source_url", None)
        fmt_sig = payload.format_signature or "auto_720p_50mb"
        if not source_url or getattr(job_service, "supports_direct_download", False) is not True:
            return
        bot_obj = getattr(message, "bot", None)
        if bot_obj is not None:
            with contextlib.suppress(Exception):
                action_kind = "upload_audio" if fmt_sig == "mp3_audio" else "upload_video"
                _fire_bg_cb(bot_obj.send_chat_action(chat_id=message.chat.id, action=action_kind))
        status_msg = await message.answer(
            format_progress_text(
                stage=ProgressStage.DOWNLOADING,
                detail="Preparing Audio (MP3)..."
                if fmt_sig == "mp3_audio"
                else "Preparing Best HD...",
                percent=0.0,
            )
        )
        try:
            enqueue_direct = getattr(job_service, "enqueue_direct_download", None)
            if callable(enqueue_direct):
                new_job_id = await enqueue_direct(
                    user_id=payload.user_id,
                    chat_id=message.chat.id,
                    status_message_id=status_msg.message_id,
                    url=source_url,
                    prefer_audio=(fmt_sig == "mp3_audio"),
                    format_signature=fmt_sig,
                )
                wait_kb = await build_cancel_keyboard(
                    store=callback_store,
                    user_id=payload.user_id,
                    job_id=str(new_job_id),
                )
                if redis_client is not None and wait_kb.inline_keyboard[0][0].callback_data:
                    with contextlib.suppress(Exception):
                        await redis_client.set(
                            f"{CANCEL_MARKUP_KEY_PREFIX}{new_job_id}",
                            wait_kb.inline_keyboard[0][0].callback_data,
                            ex=3600,
                        )
                edit_markup = getattr(status_msg, "edit_reply_markup", None)
                if callable(edit_markup):
                    with contextlib.suppress(TelegramBadRequest, TelegramNetworkError):
                        edit_res = edit_markup(reply_markup=wait_kb)
                        if inspect.isawaitable(edit_res):
                            await edit_res
        except MediaSaveoError as exc:
            await _safe_edit_callback_message(status_msg, build_error_card(exc.user_message))
        except Exception:
            await _safe_edit_callback_message(
                status_msg,
                build_error_card("Could not queue this job. Please try again."),
            )
        return

    discovery = await job_service.get_discovery(payload.job_id)
    if discovery is None:
        await _safe_answer_callback(
            callback,
            "This session has expired. Please send the link again.",
            show_alert=False,
        )
        return

    if payload.action in {"page", "back"}:
        kb = await build_multi_item_keyboard(
            store=callback_store,
            user_id=payload.user_id,
            job_id=payload.job_id,
            items=discovery.items,
            page=payload.page,
        )
        await _safe_edit_callback_message(
            message,
            build_multi_item_page_card(discovery, page=payload.page),
            reply_markup=kb,
        )
        await _safe_answer_callback(callback)
        return

    if payload.action == "item":
        item = next(
            (it for it in discovery.items if it.item_index == payload.item_index),
            None,
        )
        if item is None:
            await _safe_answer_callback(
                callback, "Selected item is no longer available.", show_alert=False
            )
            return

        fmt_kb = await build_format_keyboard(
            store=callback_store,
            user_id=payload.user_id,
            job_id=payload.job_id,
            item=item,
            show_back=len(discovery.items) > 1,
        )
        preview = (
            LinkPreviewOptions(url=item.thumbnail_url, show_above_text=True)
            if item.thumbnail_url
            else LinkPreviewOptions(is_disabled=True)
        )
        await _safe_edit_callback_message(
            message,
            build_single_item_card(item, discovery.provider_id),
            reply_markup=fmt_kb,
            link_preview_options=preview,
        )
        await _safe_answer_callback(callback)
        return

    if payload.action == "fmt":
        if payload.item_index is None or payload.format_signature is None:
            await _safe_answer_callback(callback, "Invalid format selection.", show_alert=False)
            return

        item = next(
            (it for it in discovery.items if it.item_index == payload.item_index),
            None,
        )
        title = item.title if item else None
        wait_text = format_progress_text(
            stage=ProgressStage.DOWNLOADING,
            title=title,
            percent=0.0,
        )
        wait_kb = await build_cancel_keyboard(
            store=callback_store,
            user_id=payload.user_id,
            job_id=payload.job_id,
        )
        if redis_client is not None and wait_kb.inline_keyboard[0][0].callback_data:
            with contextlib.suppress(Exception):
                await redis_client.set(
                    f"{CANCEL_MARKUP_KEY_PREFIX}{payload.job_id}",
                    wait_kb.inline_keyboard[0][0].callback_data,
                    ex=3600,
                )

        await _safe_edit_callback_message(
            message,
            wait_text,
            reply_markup=wait_kb,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
        try:
            await job_service.enqueue_processing(
                user_id=payload.user_id,
                chat_id=message.chat.id,
                status_message_id=message.message_id,
                job_id=payload.job_id,
                item_index=payload.item_index,
                format_signature=payload.format_signature,
            )
        except MediaSaveoError as exc:
            await _safe_edit_callback_message(message, build_error_card(exc.user_message))
        except Exception:
            await _safe_edit_callback_message(
                message,
                build_error_card("Could not queue this job. Please try again."),
            )
        await _safe_answer_callback(callback)
