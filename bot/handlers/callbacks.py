"""Inline callback handlers with ownership validation, tap deduplication, and stale protection."""

import contextlib

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, LinkPreviewOptions, Message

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
from core.errors.taxonomy import FetchiumError
from core.logging import bind_request_context, clear_request_context

router = Router(name="callbacks")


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
) -> None:
    if payload.action == "noop":
        await _safe_answer_callback(callback)
        return

    if payload.action == "cancel":
        await job_service.cancel_job(user_id=payload.user_id, job_id=payload.job_id)
        await _safe_edit_callback_message(
            message,
            "<b>Cancelled</b>\n\n<blockquote>This job was cancelled at your request.</blockquote>",
        )
        await _safe_answer_callback(callback, "Cancelled")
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
        except FetchiumError as exc:
            await _safe_edit_callback_message(message, build_error_card(exc.user_message))
        except Exception:
            await _safe_edit_callback_message(
                message,
                build_error_card("Could not queue this job. Please try again."),
            )
        await _safe_answer_callback(callback)
